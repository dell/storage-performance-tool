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
    io::{self, IsTerminal, LineWriter, Write},
    path::Path,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

const OUTPUT_TIMEOUT: Duration = Duration::from_millis(250);

/// Share with the engine's metrics callback via Arc. The worker never holds
/// the pending slot while doing I/O, even when switching display modes.
pub struct Display {
    pending: Arc<Mutex<Pending>>,
    wake: mpsc::SyncSender<()>,
}

#[derive(Default)]
struct Pending {
    latest: Option<Sample>,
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
                let interactive = !headless
                    && output.get_ref().is_terminal()
                    && std::env::var("TERM").as_deref() != Ok("dumb");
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
                    let (sample, result) = {
                        let mut pending = worker.lock().unwrap();
                        (pending.latest.take(), pending.result.take())
                    };
                    if let Some(sample) = sample {
                        state.draw(sample, &mut output);
                    }
                    if let Some((line, done)) = result {
                        if state.screen.take().is_some() && !state.history.is_empty() {
                            let _ = writeln!(output, "{}", state.last.line());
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
    pub fn update(&self, snapshot: &Value) {
        let Some(sample) = Sample::read(snapshot) else {
            return;
        };
        let mut pending = self.pending.lock().unwrap();
        if !pending.finished {
            pending.latest = Some(sample);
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
    bounded(move || writeln!(io::stderr(), "{message}"));
}

/// Print whole lines to stdout once the display has finished.
pub fn report(text: String) {
    bounded(move || display_output()?.write_all(text.as_bytes()));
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
    last: Sample,
    history: Vec<u64>,
}

impl State {
    fn draw(&mut self, sample: Sample, output: &mut impl Write) {
        self.record(sample);
        if let Some(mut screen) = self.screen.take() {
            if screen.0.draw(|frame| self.render(frame)).is_ok() {
                self.screen = Some(screen);
                return;
            }
            // Recover the normal terminal before falling back to text.
            drop(screen);
        }
        let _ = writeln!(output, "{}", self.last.line());
    }

    fn record(&mut self, sample: Sample) {
        const MAX_POINTS: usize = 120;
        if sample.id != self.last.id || sample.operation != self.last.operation {
            self.history.clear();
        }
        if self.history.len() == MAX_POINTS {
            self.history.remove(0);
        }
        self.history.push(sample.rate.round() as u64);
        self.last = sample;
    }

    fn render(&self, frame: &mut Frame<'_>) {
        let s = &self.last;
        let [title, stats, chart, footer] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Length(4),
            Constraint::Max(9),
            Constraint::Length(1),
        ])
        .areas(frame.area());
        let header = format!(" SPT   {}   {}   {:.1}s ", s.operation, s.id, s.elapsed);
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
        Some(Self {
            latency: timing["latency_mean_us"].as_f64(),
            duration: timing["duration_mean_us"].as_f64(),
            ttfb: timing["ttfb"]["mean_us"].as_f64(),
            progress: value["completion_percent"].as_f64(),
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
            display
                .pending
                .lock()
                .unwrap()
                .latest
                .as_ref()
                .unwrap()
                .success,
            500
        );
    }

    #[test]
    fn headless_output_uses_only_known_metrics() {
        let value = json!({"step_id":"test-001","op_type":"CREATE","elapsed_s":2.0,"count_succ":8,"count_fail":1,"bytes":256,"concurrency_curr":4,"tp_avg":3.5,"bw_avg_mib_s":2.75,"config":{"secret":"private"}});
        assert_eq!(
            Sample::read(&value).unwrap().line(),
            "test-001 CREATE 2.0s | success=8 failed=1 active=4 bytes=256 | 3.5 op/s 2.75 MiB/s"
        );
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
            state.record(Sample {
                rate: rate as f64,
                operation: "READ".into(),
                ..Sample::default()
            });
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
        state.record(Sample::default());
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
