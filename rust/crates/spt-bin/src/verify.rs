//! Native admission probe. No REST listener, step dispatch or storage requests.
use super::{Outcome, argument, controller::probe, failure};

use std::io::{self, Write};
pub(super) mod pools;
mod report;
pub(super) use report::describe;

pub fn run(args: &[String]) -> Outcome {
    let options = spt_cli::verify::parse(args).map_err(argument)?;
    for warning in &options.warnings {
        spt_tui::diagnostic(format!("Warning: {warning}"));
    }
    let results = probe(&options)?;
    let mut passed = 0;
    let mut report = String::from("Native worker session verification\n");
    for (host, result) in options.hosts.iter().zip(results) {
        let route = if host.local { "local" } else { "ssh" };
        let label = &host.label;
        match result {
            Ok(probe) => {
                let status = if probe.passed {
                    passed += 1;
                    "PASS"
                } else {
                    "FAIL"
                };
                report.push_str(&format!("[{route}] {label}: {status} ({})\n", probe.source));
                report.push_str(&probe.details);
            }
            Err(reason) => report.push_str(&format!("[{route}] {label}: FAIL ({reason})\n")),
        }
    }
    report.push_str(&format!(
        "{passed}/{} passed, {} required\n",
        options.hosts.len(),
        options.minimum
    ));
    io::stdout()
        .write_all(report.as_bytes())
        .map_err(|_| failure("cannot write verification report".into()))?;
    if passed < options.minimum {
        return Err(failure("too few workers passed verification".into()));
    }
    Ok(())
}
