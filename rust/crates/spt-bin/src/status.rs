use super::{Outcome, argument, control, failure};
use spt_api::inspect::{Inspector, Metrics, Report, Run};
use std::{
    env,
    io::{self, Write},
    time::Duration,
};
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};

pub fn run(args: &[String]) -> Outcome {
    let options = spt_cli::status::parse(args).map_err(argument)?;
    let token = if options.use_api_token {
        Some(
            env::var("SPT_API_TOKEN")
                .map_err(|_| argument("set SPT_API_TOKEN in the environment".into()))?,
        )
    } else {
        None
    };
    let client = Inspector::new(token.as_deref()).map_err(|e| argument(e.into()))?;
    let runtime = control()?;
    let port = options.port;
    let mut output = String::new();
    if port == 43234 {
        output.push_str(&format!(
            "Note: spt now defaults to port {} (Spt standard). Using legacy port {port}.\n",
            spt_core::DEFAULT_API_PORT
        ));
    }
    output.push_str(&format!("Node status (port {port})\n"));
    let mut failed = Vec::new();
    for (index, host) in options.hosts.iter().enumerate() {
        let role = if index == 0 { "entry" } else { "worker" };
        let label = &host.label;
        match runtime.block_on(client.inspect(&host.address, port)) {
            Ok(report) => output.push_str(&summary(report, label, role, token.as_deref())),
            Err(error) => {
                output.push_str(&format!("❌ [{role}] {label}: NOT READY (http 0, status=unknown)\n  warn: ready probe failed: {error}\n"));
                failed.push(format!("{label}: ready probe failed: {error}"));
            }
        }
    }
    // An OS resolver call can outlive a cancelled connect. Do not wait for it on exit.
    runtime.shutdown_background();
    io::stdout()
        .write_all(output.as_bytes())
        .map_err(|_| failure("cannot write node status".into()))?;
    if failed.is_empty() {
        Ok(())
    } else {
        Err(failure(format!(
            "status failed for {} host(s): {}",
            failed.len(),
            failed.join("; ")
        )))
    }
}

// Never let a peer add terminal commands, forge summary lines or echo the bearer.
fn field(value: &str, token: Option<&str>) -> String {
    if token.is_some_and(|t| value.contains(t)) {
        return spt_core::redaction::MASK.into();
    }
    // Keep the full v5 ApiStatus failure message, including multibyte text.
    // Check the original value for the token before cutting a field short.
    const FIELD_CHARS: usize = 1024;
    let mut chars = value.chars();
    let mut text: String = chars
        .by_ref()
        .take(FIELD_CHARS)
        .map(|c| {
            if c.is_control() || matches!(c, '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}') {
                '\u{fffd}'
            } else {
                c
            }
        })
        .collect();
    if chars.next().is_some() {
        text.push('…');
    }
    text
}

fn summary(report: Report, label: &str, fallback: &str, token: Option<&str>) -> String {
    let ready = report.ready;
    let (icon, state) = if ready.ready {
        ("✅", "READY")
    } else {
        ("❌", "NOT READY")
    };
    let role = if ready.role.is_empty() {
        fallback.into()
    } else {
        field(&ready.role, token)
    };
    let status = if ready.status.trim().is_empty() {
        "unknown".into()
    } else {
        field(&ready.status, token)
    };
    let mut out = format!(
        "{icon} [{role}] {label}: {state} (http {}, status={status}",
        report.code
    );
    if !ready.node_id.is_empty() {
        out.push_str(&format!(", node={}", field(&ready.node_id, token)));
    }
    out.push_str(")\n");

    let mut warnings = Vec::new();
    if let Err(e) = report.health {
        warnings.push(format!("health probe failed: {e}"));
    }
    match report.run {
        Ok(run) => {
            let parts = run_parts(run, token);
            if !parts.is_empty() {
                out.push_str(&format!("  run: {}\n", parts.join(", ")));
            }
        }
        Err(e) => warnings.push(format!("status probe failed: {e}")),
    }
    match report.metrics {
        Ok(row) => out.push_str(&format!("  metrics: {}\n", metric_parts(row).join(", "))),
        Err(e) => warnings.push(format!("metrics probe failed: {e}")),
    }
    if !warnings.is_empty() {
        warnings.sort();
        out.push_str(&format!("  warn: {}\n", warnings.join("; ")));
    }
    out
}

fn run_parts(run: Run, token: Option<&str>) -> Vec<String> {
    let mut parts = Vec::new();
    if !run.state.trim().is_empty() {
        parts.push(format!(
            "state={}",
            field(run.state.trim(), token).to_uppercase()
        ));
    }
    if let Some(id) = run.run_id.filter(|&id| id != 0) {
        parts.push(format!("run={id}"));
    } else if !run.legacy_id.trim().is_empty() {
        parts.push(format!("run={}", field(run.legacy_id.trim(), token)));
    }
    if let Some(progress) = run.progress.filter(|&p| p > 0.0) {
        parts.push(format!("progress={progress:.1}%"));
    }
    if !run.message.is_empty() {
        parts.push(format!("message={:?}", field(&run.message, token)));
    }
    parts
}

fn metric_parts(row: Metrics) -> Vec<String> {
    let state = match row.test_state {
        0 => "IDLE".into(),
        1 => "RUNNING".into(),
        2 => "COMPLETED".into(),
        n => format!("UNKNOWN({n})"),
    };
    let mut parts = vec![format!("state={state}")];
    let completion = row.completion_percent;
    if completion != 0 {
        parts.push(format!("completion={completion}%"));
    }
    let overall = row.overall_completion_percent;
    if overall != 0 && overall != completion {
        parts.push(format!("overall={overall}%"));
    }
    let ops = row.operations.success_rate_last.round() as i64;
    if ops > 0 {
        parts.push(format!("ops={ops}/s"));
    }
    let throughput = row.bandwidth.bytes_rate_last / 1048576.0;
    if throughput > 0.0 {
        parts.push(format!("throughput={throughput:.1}MiB/s"));
    }
    if let Ok(sample) = OffsetDateTime::parse(&row.sample_ts, &Rfc3339)
        && let Some(utc) = sample.checked_to_offset(UtcOffset::UTC)
        && let Ok(text) = utc.replace_nanosecond(0).unwrap().format(&Rfc3339)
    {
        let age = (OffsetDateTime::now_utc() - utc)
            .try_into()
            .unwrap_or_default();
        parts.push(format!("sample={text} ({} ago)", duration(age)));
    }
    if row.unbounded {
        parts.push("unbounded".into());
    }
    parts
}

fn duration(age: Duration) -> String {
    match age.as_secs() {
        0 if !age.is_zero() => format!("{age:?}"),
        s @ 0..60 => format!("{s}s"),
        s @ 60..3600 => format!("{}m{}s", s / 60, s % 60),
        s => format!("{}h{}m{}s", s / 3600, s / 60 % 60, s % 60),
    }
}
