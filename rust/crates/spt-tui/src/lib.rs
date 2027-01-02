//! Render live engine snapshots. No polling, input thread, or per-operation work.
use ratatui::{
    Frame, Terminal,
    backend::CrosstermBackend,
    crossterm::{
        execute,
        terminal::{EnterAlternateScreen, LeaveAlternateScreen},
    },
    layout::{Constraint, Layout},
    style::{Color, Stylize},
    text::Line,
    widgets::{Block, Paragraph, Sparkline},
};
use serde_json::Value;
use std::{
    fs::File,
    io::{self, IsTerminal, LineWriter, Read, Write},
    path::Path,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};
use time::OffsetDateTime;

const OUTPUT_TIMEOUT: Duration = Duration::from_millis(250);

static TRACE: Mutex<Option<Trace>> = Mutex::new(None);

struct Trace {
    file: File,
    /// The line that says what it is comes before the next one.
    new: bool,
}

/// From now on, everything that this process tells its user also goes to
/// `file`, with its time. A `new` one begins with a line that says what it is.
pub fn trace(file: File, new: bool) {
    *TRACE.lock().unwrap() = Some(Trace { file, new });
}

/// The first line of a trace.
const TITLE: &str = "# Trace of SPT v6, with times in UTC";
/// How the first lines of those of v5 begin. The second one ends with a time.
const OLD_TITLES: [[&str; 3]; 3] = [
    ["# Trace file: ", "# Generated: ", "# Command: "],
    ["# TUI trace file: ", "# Generated: ", "# Command: "],
    [
        "Multi-Host Headless Mode Trace - ",
        "Started: ",
        "Runtime: ",
    ],
];

/// Whether this is a trace. Lines with a time are in all kinds of logs, so
/// only the first ones tell. It reads no more than those need, which can have
/// the longest path of a file.
pub fn is_trace(file: impl Read) -> io::Result<bool> {
    let mut begin = Vec::new();
    file.take(8192).read_to_end(&mut begin)?;
    let mut lines = begin.split_inclusive(|byte| *byte == b'\n');
    let mut line = || lines.next().and_then(|line| line.strip_suffix(b"\n"));
    let [first, second, third] = std::array::from_fn(|_| line().unwrap_or_default());
    let old = |title: &[&str; 3]| {
        let [name, time, next] = title.map(str::as_bytes);
        let time = second.strip_prefix(time);
        first.starts_with(name) && time.is_some_and(is_time) && third.starts_with(next)
    };
    Ok(first == TITLE.as_bytes() || OLD_TITLES.iter().any(old))
}

/// Whether this is a time such as `2026-12-31 23:59:59`.
fn is_time(text: &[u8]) -> bool {
    let form = b"0000-00-00 00:00:00";
    text.len() == form.len()
        && text.iter().zip(form).all(|(byte, form)| match form {
            b'0' => byte.is_ascii_digit(),
            _ => byte == form,
        })
}

/// Add lines to the trace, if there is one. An output that fails is no reason
/// to stop a run.
pub fn note(text: &str) {
    write_trace(|| {
        let now = OffsetDateTime::now_utc();
        let (hour, minute, second) = now.to_hms();
        let now = format!("{} {hour:02}:{minute:02}:{second:02}", now.date());
        let lines = text.lines().map(|line| format!("[{now}] {line}\n"));
        lines.collect()
    });
}

fn write_trace(text: impl FnOnce() -> String) {
    let mut trace = TRACE.lock().unwrap();
    let Some(Trace { file, new }) = &mut *trace else {
        return;
    };
    // Another run can have begun to add to the same file.
    let first = std::mem::take(new) && file.metadata().is_ok_and(|file| file.len() == 0);
    let title = if first { TITLE } else { "" };
    let end = if title.is_empty() { "" } else { "\n" };
    let text = format!("{title}{end}{}", text());
    if let Err(e) = file.write_all(text.as_bytes()) {
        *trace = None;
        drop(trace);
        let _ = writeln!(io::stderr(), "Warning: the trace file ends here: {e}");
    }
}

/// Share with the engine's metrics callback via Arc. The worker never holds
/// the pending slot while doing I/O, even when switching display modes.
pub struct Display {
    pending: Arc<Mutex<Pending>>,
    wake: mpsc::SyncSender<()>,
}

#[derive(Default)]
struct Pending {
    latest: Option<Vec<Sample>>,
    result: Option<(String, mpsc::Sender<()>)>,
    finished: bool,
}

impl Display {
    pub fn new(headless: bool, minimal: bool) -> Self {
        let pending = Arc::new(Mutex::new(Pending::default()));
        let (wake, rx) = mpsc::sync_channel(1);
        let worker = pending.clone();
        // Output is best effort. Dropping the display also closes the channel.
        let _ = thread::Builder::new()
            .name("spt-display".into())
            .spawn(move || {
                let Ok(mut output) = display_output() else {
                    return;
                };
                let interactive = !headless && is_screen(output.get_ref());
                let mut state = State {
                    screen: if interactive {
                        Screen::open(output.get_ref()).ok()
                    } else {
                        None
                    },
                    minimal,
                    ..State::default()
                };
                while rx.recv().is_ok() {
                    let (samples, result) = {
                        let mut pending = worker.lock().unwrap();
                        (pending.latest.take(), pending.result.take())
                    };
                    if let Some(samples) = samples {
                        for sample in &samples {
                            note(&sample.line());
                        }
                        state.draw(samples, &mut output);
                    }
                    if let Some((line, done)) = result {
                        note(&line);
                        if state.screen.take().is_some() {
                            state.print(&mut output);
                        }
                        let _ = writeln!(output, "{line}");
                        let _ = done.send(());
                        break;
                    }
                }
            });
        Self { pending, wake }
    }

    /// Slow consumers skip intermediate samples without losing the latest one.
    /// A mixed step has a row for each of its operations.
    pub fn update(&self, snapshot: &Value) {
        let samples = match snapshot {
            Value::Array(rows) => rows.iter().map(Sample::read).collect(),
            row => Sample::read(row).map(|sample| vec![sample]),
        };
        let Some(samples) = samples.filter(|samples: &Vec<_>| !samples.is_empty()) else {
            return;
        };
        let mut pending = self.pending.lock().unwrap();
        if !pending.finished {
            pending.latest = Some(samples);
            let _ = self.wake.try_send(());
        }
    }

    /// Leave a bounded interval for terminal restoration and the result line.
    /// If the consumer stops reading, only the display worker can be stuck.
    pub fn finish(&self, success: bool, output: &Path) {
        let (done, ack) = mpsc::channel();
        {
            let mut pending = self.pending.lock().unwrap();
            if pending.finished {
                return;
            }
            pending.finished = true;
            pending.result = Some((result_line(success, output), done));
        }
        if !matches!(
            self.wake.try_send(()),
            Err(mpsc::TrySendError::Disconnected(_))
        ) {
            let _ = ack.recv_timeout(OUTPUT_TIMEOUT);
        }
    }
}

/// Whether the output can show more than lines.
fn is_screen(output: &File) -> bool {
    output.is_terminal() && std::env::var("TERM").as_deref() != Ok("dumb")
}

/// Whether a display without `headless` takes the whole screen.
pub fn interactive(headless: bool) -> bool {
    !headless && display_output().is_ok_and(|output| is_screen(output.get_ref()))
}

// A blocked writer must not hold the global stdout lock or leave data in
// Rust's process-wide buffer for the main thread to flush during exit.
fn display_output() -> io::Result<LineWriter<File>> {
    #[cfg(unix)]
    let handle = std::os::fd::AsFd::as_fd(&io::stdout()).try_clone_to_owned()?;
    #[cfg(windows)]
    let handle = std::os::windows::io::AsHandle::as_handle(&io::stdout()).try_clone_to_owned()?;
    Ok(LineWriter::new(File::from(handle)))
}

/// A shell may redirect stderr to the same blocked pipe as progress output.
pub fn diagnostic(message: String) {
    bounded(move || {
        note(&message);
        writeln!(io::stderr(), "{message}")
    });
}

/// Print whole lines to stdout once the display has finished.
pub fn report(text: String) {
    bounded(move || {
        note(&text);
        display_output()?.write_all(text.as_bytes())
    });
}

fn bounded(write: impl FnOnce() -> io::Result<()> + Send + 'static) {
    let (done, ack) = mpsc::channel();
    let _ = thread::Builder::new()
        .name("spt-diagnostic".into())
        .spawn(move || {
            let _ = write();
            let _ = done.send(());
        });
    let _ = ack.recv_timeout(OUTPUT_TIMEOUT);
}

fn result_line(success: bool, output: &Path) -> String {
    let status = if success { "completed" } else { "failed" };
    let path = output.to_string_lossy();
    let safe = if path.contains("://") {
        "***".into()
    } else {
        path.escape_debug().to_string()
    };
    format!("Run {status} | Results: {safe}")
}

// Leave cooked input and Ctrl-C handling with the caller. Never install process-wide hooks.
struct Screen(Terminal<CrosstermBackend<io::BufWriter<File>>>);

impl Screen {
    fn open(output: &File) -> io::Result<Self> {
        let writer = io::BufWriter::new(output.try_clone()?);
        let mut screen = Self(Terminal::new(CrosstermBackend::new(writer))?);
        execute!(screen.0.backend_mut(), EnterAlternateScreen)?;
        Ok(screen)
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        let _ = self.0.show_cursor();
        let _ = execute!(self.0.backend_mut(), LeaveAlternateScreen);
    }
}

#[derive(Default)]
struct State {
    screen: Option<Screen>,
    minimal: bool,
    last: Vec<Sample>,
    history: Vec<u64>,
}

impl State {
    fn draw(&mut self, samples: Vec<Sample>, output: &mut impl Write) {
        self.record(samples);
        if let Some(mut screen) = self.screen.take() {
            if screen.0.draw(|frame| self.render(frame)).is_ok() {
                self.screen = Some(screen);
                return;
            }
            // Recover the normal terminal before falling back to text.
            drop(screen);
        }
        self.print(output);
    }

    fn print(&self, output: &mut impl Write) {
        for sample in &self.last {
            let _ = writeln!(output, "{}", sample.line());
        }
    }

    fn record(&mut self, samples: Vec<Sample>) {
        const MAX_POINTS: usize = 120;
        let step = |samples: &[Sample]| -> Vec<_> {
            let names = samples.iter().map(|s| (s.id.clone(), s.operation.clone()));
            names.collect()
        };
        if step(&samples) != step(&self.last) {
            self.history.clear();
        }
        if self.history.len() == MAX_POINTS {
            self.history.remove(0);
        }
        let rate: f64 = samples.iter().map(|sample| sample.rate).sum();
        self.history.push(rate.round() as u64);
        self.last = samples;
    }

    /// One operation of a mixed step, or of one of several steps.
    fn operation(sample: &Sample, several: bool) -> Line<'static> {
        let failed = format!("  failed {}", sample.fail);
        let name = match several {
            true => format!(" {} {:<7}", sample.id, sample.operation),
            false => format!(" {:<7}", sample.operation),
        };
        Line::from(vec![
            name.bold(),
            format!("{:>12}", sample.success).green(),
            if sample.fail == 0 {
                failed.white()
            } else {
                failed.red()
            },
            format!(
                "  active {}  {:.1} op/s  {:.2} MiB/s  {:.1} us",
                sample.active,
                sample.rate,
                sample.bandwidth,
                sample.latency.unwrap_or_default()
            )
            .into(),
        ])
    }

    fn render(&self, frame: &mut Frame<'_>) {
        let Some(s) = self.last.first() else {
            return;
        };
        let mixed = self.last.len() > 1;
        let height = if mixed { self.last.len() + 1 } else { 4 };
        let [title, stats, chart, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(height as u16),
            Constraint::Max(9),
            Constraint::Length(1),
        ])
        .areas(frame.area());
        let names: Vec<_> = self.last.iter().map(|s| &*s.operation).collect();
        let operation = match names.len() {
            0..=4 => names.join(" + "),
            n => format!("{n} loads"),
        };
        let steps = self.last.chunk_by(|one, next| one.id == next.id).count();
        let several = steps > 1;
        let mut header = match several {
            true => format!(" SPT   {steps} steps "),
            false => format!(" SPT   {operation}   {}   {:.1}s ", s.id, s.elapsed),
        };
        if let Some((present, all)) = self.last.iter().find_map(|s| s.coverage) {
            header.push_str(&format!("  {present} of {all} workers "));
        }
        frame.render_widget(Line::from(header).black().on_cyan().bold(), title);
        let errors = format!("    Failed  {}", s.fail);
        let mut lines = vec![
            Line::from(vec![
                format!(" Success  {}", s.success).green(),
                if s.fail == 0 {
                    errors.white()
                } else {
                    errors.red()
                },
            ]),
            Line::from(format!(
                " Rate     {:.1} op/s    {:.2} MiB/s",
                s.rate, s.bandwidth
            )),
            Line::from(format!(" Active   {}    Bytes  {}", s.active, s.bytes)),
        ];
        let details = s.details();
        if !details.is_empty() {
            lines.push(Line::from(details));
        }
        if mixed {
            let of = |sample| Self::operation(sample, several);
            lines = self.last.iter().map(of).collect();
            if let Some(percent) = s.progress.filter(|_| !several) {
                lines.push(Line::from(format!(" {percent:.0}%")));
            }
        }
        frame.render_widget(Paragraph::new(lines), stats);
        if !self.minimal && chart.height >= 3 {
            let offset = self
                .history
                .len()
                .saturating_sub(usize::from(chart.width.saturating_sub(2)));
            frame.render_widget(
                Sparkline::default()
                    .block(Block::bordered().title(" Operations per second "))
                    .data(self.history[offset..].iter().copied())
                    .style(Color::Cyan),
                chart,
            );
        }
        frame.render_widget(Line::from(" Ctrl+C to stop ").dark_gray(), footer);
    }
}

#[derive(Default)]
struct Sample {
    id: String,
    operation: String,
    elapsed: f64,
    success: u64,
    fail: u64,
    bytes: u64,
    active: u64,
    rate: f64,
    bandwidth: f64,
    latency: Option<f64>,
    duration: Option<f64>,
    ttfb: Option<f64>,
    progress: Option<f64>,
    /// How many of the workers the numbers are from, when some are missing.
    coverage: Option<(usize, usize)>,
}

impl Sample {
    fn read(value: &Value) -> Option<Self> {
        // Both the native NodeMetricsJson and a v5 /metrics/json row are supported.
        // Never serialize arbitrary fields (including config, URLs, or script output).
        let label = |key: &str| {
            value[key]
                .as_str()
                .filter(|s| {
                    !s.is_empty()
                        && s.len() <= 128
                        && s.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                })
                .unwrap_or("-")
                .to_owned()
        };
        let success = value["count_succ"]
            .as_u64()
            .or_else(|| value["operations"]["success_count"].as_u64())?;
        let fail = value["count_fail"]
            .as_u64()
            .or_else(|| value["operations"]["failed_count"].as_u64())?;
        let bytes = value["bytes"]
            .as_u64()
            .or_else(|| value["bandwidth"]["bytes_total"].as_u64())
            .unwrap_or(0);
        let elapsed = value["elapsed_s"]
            .as_f64()
            .or_else(|| value["elapsed_time_seconds"].as_f64())
            .unwrap_or(0.0);
        let per_second = |total: u64| {
            if elapsed > 0.0 {
                total as f64 / elapsed
            } else {
                0.0
            }
        };
        let timing = &value["timing"];
        let nodes = |key: &str| value[key].as_array().map(Vec::len);
        Some(Self {
            coverage: nodes("contributors_present")
                .zip(nodes("nodes_present"))
                .filter(|(present, all)| present < all),
            latency: timing["latency_mean_us"].as_f64(),
            duration: timing["duration_mean_us"].as_f64(),
            ttfb: timing["ttfb"]["mean_us"].as_f64(),
            // A mixed step is as far as its operations are together.
            progress: value["overall_completion_percent"]
                .as_f64()
                .or_else(|| value["completion_percent"].as_f64()),
            id: label("step_id"),
            operation: label("op_type"),
            elapsed,
            success,
            fail,
            bytes,
            active: value["concurrency_curr"]
                .as_u64()
                .or_else(|| value["concurrency"]["current"].as_u64())
                .unwrap_or(0),
            rate: value["tp_avg"]
                .as_f64()
                .unwrap_or_else(|| per_second(success)),
            bandwidth: value["bw_avg_mib_s"]
                .as_f64()
                .unwrap_or_else(|| per_second(bytes) / 1048576.0),
        })
    }

    fn details(&self) -> String {
        let mut fields = Vec::new();
        if let Some(percent) = self.progress {
            fields.push(format!("{percent:.0}%"));
        }
        for (key, value) in [
            ("latency", self.latency),
            ("duration", self.duration),
            ("TTFB", self.ttfb),
        ] {
            if let Some(us) = value {
                fields.push(format!("{key} {us:.1} us"));
            }
        }
        fields.join("   ")
    }

    fn line(&self) -> String {
        let mut line = format!(
            "{} {} {:.1}s | success={} failed={} active={} bytes={} | {:.1} op/s {:.2} MiB/s",
            self.id,
            self.operation,
            self.elapsed,
            self.success,
            self.fail,
            self.active,
            self.bytes,
            self.rate,
            self.bandwidth
        );
        let details = self.details();
        if !details.is_empty() {
            line.push_str(" | ");
            line.push_str(&details);
        }
        if let Some((present, all)) = self.coverage {
            line.push_str(&format!(" | {present} of {all} workers"));
        }
        line
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;
    use serde_json::json;

    #[test]
    fn slow_display_retains_one_wakeup_and_only_the_newest_sample() {
        let (wake, rx) = mpsc::sync_channel(1);
        let display = Display {
            pending: Arc::new(Mutex::new(Pending::default())),
            wake,
        };
        for count in 1..=500 {
            display.update(&json!({"count_succ":count, "count_fail":0}));
        }
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());
        assert_eq!(
            display.pending.lock().unwrap().latest.as_ref().unwrap()[0].success,
            500
        );
    }

    #[test]
    fn several_steps_have_no_common_name_or_progress() {
        let row = |id, op, success| {
            json!({"step_id":id,"op_type":op,"count_succ":success,"count_fail":0,"tp_avg":1.0,
                "completion_percent":10.0,"overall_completion_percent":40.0})
        };
        let rows = [
            row("one", "READ", 30),
            row("one", "STAT", 7),
            row("two", "CREATE", 5),
        ];
        let mut state = State::default();
        state.record(rows.iter().map(|row| Sample::read(row).unwrap()).collect());
        let mut terminal = Terminal::new(TestBackend::new(80, 16)).unwrap();
        terminal.draw(|frame| state.render(frame)).unwrap();
        let view = terminal.backend().to_string();
        let shown = ["SPT   2 steps ", "one READ", "one STAT", "two CREATE"];
        assert!(shown.iter().all(|text| view.contains(text)), "{view}");
        assert!(!view.contains('%') && !view.contains("READ +"), "{view}");
    }

    #[test]
    fn every_operation_of_a_mixed_step_is_shown() {
        let row = |op, success, rate| {
            json!({"step_id":"mixed","op_type":op,"count_succ":success,"count_fail":1,"tp_avg":rate,
                "completion_percent":10.0,"overall_completion_percent":40.0})
        };
        let rows = [row("READ", 30, 3.0), row("STAT", 7, 2.0)];
        let mut state = State::default();
        let mut output = Vec::new();
        let read = || rows.iter().map(|row| Sample::read(row).unwrap()).collect();
        state.draw(read(), &mut output);
        let output = String::from_utf8(output).unwrap();
        assert_eq!(output.lines().count(), 2);
        assert!(output.contains("mixed READ 0.0s | success=30 failed=1"));
        assert!(output.contains("mixed STAT 0.0s | success=7 failed=1") && output.contains("40%"));
        state.record(read());
        assert_eq!(state.history, [5, 5]);
        state.last[0].coverage = Some((1, 2));
        for size in [(80, 16), (8, 2)] {
            let mut terminal = Terminal::new(TestBackend::new(size.0, size.1)).unwrap();
            terminal.draw(|frame| state.render(frame)).unwrap();
            let view = terminal.backend().to_string();
            assert!(
                size.0 == 8
                    || [
                        "READ + STAT",
                        "READ",
                        "30",
                        "STAT",
                        "2.0 op/s",
                        "40%",
                        "1 of 2 workers"
                    ]
                    .iter()
                    .all(|text| view.contains(text)),
                "{view}"
            );
        }
        // Display::update reads them the same way, but not a list with others.
        let display = Display {
            pending: Arc::default(),
            wake: mpsc::sync_channel(1).0,
        };
        let latest = || display.pending.lock().unwrap().latest.take();
        display.update(&json!([rows[0], {"secret":"private"}]));
        assert!(latest().is_none());
        display.update(&json!([]));
        assert!(latest().is_none());
        display.update(&json!(rows));
        assert_eq!(latest().unwrap().len(), 2);
    }

    #[test]
    fn headless_output_uses_only_known_metrics() {
        let value = json!({"step_id":"test-001","op_type":"CREATE","elapsed_s":2.0,"count_succ":8,"count_fail":1,"bytes":256,"concurrency_curr":4,"tp_avg":3.5,"bw_avg_mib_s":2.75,"config":{"secret":"private"}});
        assert_eq!(
            Sample::read(&value).unwrap().line(),
            "test-001 CREATE 2.0s | success=8 failed=1 active=4 bytes=256 | 3.5 op/s 2.75 MiB/s"
        );
        let mut fleet = json!({"step_id":"s","op_type":"READ","count_succ":1,"count_fail":0,
            "nodes_present":["a","b","c"],"contributors_present":["a","c"]});
        let line = Sample::read(&fleet).unwrap().line();
        assert!(line.ends_with("MiB/s | 2 of 3 workers"), "{line}");
        fleet["contributors_present"] = fleet["nodes_present"].clone();
        assert!(!Sample::read(&fleet).unwrap().line().contains("workers"));
        assert!(Sample::read(&json!({"secret":"private"})).is_none());
        assert_eq!(
            result_line(false, Path::new("out")),
            "Run failed | Results: out"
        );
        assert!(!result_line(true, Path::new("http://private@host")).contains("private"));
        assert!(!result_line(true, Path::new("out\x1b[2J")).contains('\x1b'));
    }

    #[test]
    fn redirected_callback_emits_one_result_and_no_terminal_escapes() {
        use std::{env, process::Command};
        if env::var_os("SPT_TUI_TEST_CHILD").is_some() {
            let display = Display::new(false, false);
            let sample = json!({"op_type":"READ", "count_succ":12,"count_fail":0});
            display.update(&sample);
            display.finish(true, Path::new("results"));
            display.update(&sample);
            display.finish(false, Path::new("late"));
            return;
        }
        let output = Command::new(env::current_exe().unwrap())
            .env("SPT_TUI_TEST_CHILD", "1")
            .args([
                "--exact",
                "tests::redirected_callback_emits_one_result_and_no_terminal_escapes",
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
        let out = String::from_utf8(output.stdout).unwrap();
        assert_eq!(out.matches("success=12").count(), 1);
        assert_eq!(out.matches("Results:").count(), 1);
        assert!(out.contains("Run completed | Results: results"));
        assert!(!out.contains('\x1b'));
    }

    #[test]
    fn nested_metrics_and_untrusted_text() {
        let value = json!({"op_type":"READ","step_id":"\u{1b}[0mprivate","elapsed_time_seconds":2.0,"operations":{"success_count":6,"failed_count":1},"bandwidth":{"bytes_total":1048576},"concurrency":{"current":3}});
        assert_eq!(
            Sample::read(&value).unwrap().line(),
            "- READ 2.0s | success=6 failed=1 active=3 bytes=1048576 | 3.0 op/s 0.50 MiB/s"
        );
    }

    #[test]
    fn optional_timing_fields_are_only_shown_when_available() {
        let mut row = json!({
            "operations": {"success_count":1, "failed_count":0},
            "completion_percent":50,
            "timing": {"duration_mean_us":23.5, "latency_mean_us":9.9}
        });
        let line = Sample::read(&row).unwrap().line();
        assert!(
            line.contains("50%")
                && line.contains("duration 23.5 us")
                && line.contains("latency 9.9 us")
        );
        assert!(!line.contains("TTFB"));
        row["timing"]["ttfb"] = json!({"mean_us":1.5});
        assert!(Sample::read(&row).unwrap().line().contains("TTFB 1.5 us"));
    }

    #[test]
    fn dashboard_handles_small_terminals_and_bounds_history() {
        let mut state = State::default();
        for rate in 0..500 {
            state.record(vec![Sample {
                rate: rate as f64,
                operation: "READ".into(),
                ..Sample::default()
            }]);
        }
        assert_eq!(state.history.len(), 120);
        for minimal in [true, false] {
            state.minimal = minimal;
            let mut terminal = Terminal::new(TestBackend::new(80, 16)).unwrap();
            terminal.draw(|frame| state.render(frame)).unwrap();
            let view = terminal.backend().to_string();
            assert!(view.contains("READ"));
            assert!(view.contains("499.0 op/s"));
            assert_eq!(view.contains("Operations per second"), !minimal);
            let mut small = Terminal::new(TestBackend::new(8, 2)).unwrap();
            small.draw(|frame| state.render(frame)).unwrap();
        }
        state.record(vec![Sample::default()]);
        assert_eq!(state.history, [0]);
    }

    #[test]
    fn native_samples_and_partial_rows() {
        let m =
            spt_metrics::native::StepMetrics::new(&json!({}), "read", spt_core::OpType::Read, 1, 1)
                .unwrap();
        assert!(Sample::read(&json!({"step_id":"read"})).is_none());
        m.record(0, true, 512, 20, 5);
        let live = m.json();
        assert_eq!(live["metrics_schema"], 5);
        assert_eq!(Sample::read(&live).unwrap().success, 1);
        m.record(0, false, 123, 20, 5);
        m.finish();
        let terminal = m.json();
        assert_eq!(terminal["test_state"], 2);
        let sample = Sample::read(&terminal).unwrap();
        assert_eq!(
            (sample.success, sample.fail, sample.bytes, sample.active),
            (1, 1, 512, 0)
        );
    }
}
