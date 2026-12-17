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
    io::{self, IsTerminal, Write},
    path::Path,
    sync::Mutex,
};

/// Share with the engine's metrics callback via Arc. Redirected output is always plain text.
pub struct Display(Mutex<State>);

impl Display {
    pub fn new(headless: bool, minimal: bool) -> Self {
        let interactive = !headless
            && io::stdout().is_terminal()
            && std::env::var("TERM").as_deref() != Ok("dumb");
        Self(Mutex::new(State {
            screen: if interactive {
                Screen::open().ok()
            } else {
                None
            },
            minimal,
            ..State::default()
        }))
    }

    /// Called once per live or terminal snapshot, in time order.
    pub fn update(&self, snapshot: &Value) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.finished {
            return;
        }
        let Some(sample) = Sample::read(snapshot) else {
            return;
        };
        state.record(sample);
        if let Some(mut screen) = state.screen.take() {
            if screen.0.draw(|frame| state.render(frame)).is_ok() {
                state.screen = Some(screen);
                return;
            }
            // Recover the normal terminal before falling back to text.
            drop(screen);
        }
        let _ = writeln!(io::stdout(), "{}", state.last.line());
    }

    /// Restore the terminal and leave a durable result line. Late callbacks are ignored.
    pub fn finish(&self, success: bool, output: &Path) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.finished {
            return;
        }
        state.finished = true;
        if state.screen.take().is_some() && !state.history.is_empty() {
            let _ = writeln!(io::stdout(), "{}", state.last.line());
        }
        let _ = writeln!(io::stdout(), "{}", result_line(success, output));
    }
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
struct Screen(Terminal<CrosstermBackend<io::Stdout>>);

impl Screen {
    fn open() -> io::Result<Self> {
        let screen = Self(Terminal::new(CrosstermBackend::new(io::stdout()))?);
        execute!(io::stdout(), EnterAlternateScreen)?;
        Ok(screen)
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        let _ = self.0.show_cursor();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
    }
}

#[derive(Default)]
struct State {
    screen: Option<Screen>,
    minimal: bool,
    finished: bool,
    last: Sample,
    history: Vec<u64>,
}

impl State {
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
}
