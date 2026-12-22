//! Native admission probe. No REST listener, step dispatch or storage requests.
use super::{Outcome, argument, failure};
use spt_cli::verify::Verify;
use std::io::{self, Write};

pub fn run(args: &[String]) -> Outcome {
    let options = spt_cli::verify::parse(args).map_err(argument)?;
    let results = probe(&options)?;
    let mut passed = 0;
    let mut report = String::from("Native worker session verification\n");
    for (host, result) in options.hosts.iter().zip(results) {
        let route = if host.local { "local" } else { "ssh" };
        let label = &host.label;
        match result {
            Ok(source) => {
                passed += 1;
                report.push_str(&format!("[{route}] {label}: PASS ({source})\n"));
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

type Probe = Result<&'static str, &'static str>;

#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn probe(_: &Verify) -> Result<Vec<Probe>, (u8, String)> {
    Err(failure(
        "native verification requires Linux x86-64 or arm64".into(),
    ))
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod linux;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
use linux::probe;
