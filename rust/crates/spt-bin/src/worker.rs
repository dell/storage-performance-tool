//! Private launcher entry point. Never read a profile, start REST or run a scenario here.
use super::{Outcome, argument, failure, scope::Slice};

pub fn start(args: &[String], scoped: bool) -> Outcome {
    // Keep the launch protocol separate from engine settings and API options.
    let name = match args {
        [] if !scoped => None,
        [flag, name] if flag == "--cgroup-slice" => Some(name.as_str()),
        [arg] if arg.starts_with("--cgroup-slice=") => arg.strip_prefix("--cgroup-slice="),
        _ => return Err(argument("invalid worker session options".into())),
    };
    let slice = name
        .map(Slice::parse)
        .transpose()
        .map_err(|e| argument(e.into()))?;
    serve(slice, scoped)
}

#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn serve(_: Option<Slice>, _: bool) -> Outcome {
    Err(failure(
        "worker sessions require Linux x86-64 or arm64".into(),
    ))
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn serve(slice: Option<Slice>, scoped: bool) -> Outcome {
    use spt_cluster::session::Stop;
    use std::time::Duration;

    const INVENTORY_BYTES: u64 = 64 * 1024 * 1024 * 1024;
    const LEASE: Duration = Duration::from_secs(15);
    const DRAIN: Duration = Duration::from_secs(30);
    let build = super::build();
    if let Some(slice) = slice {
        spt_orchestrator::check_worker_session(&build).map_err(|e| failure(e.into()))?;
        slice.enter(scoped).map_err(|e| failure(e.into()))?;
    }
    // Set a private mask before the first worker thread or file is created.
    rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o077));
    let runtime = super::control()?;
    let result = runtime.block_on(async {
        tokio::select! {
            biased;
            _ = super::signal() => None,
            outcome = spt_orchestrator::serve_session(build, LEASE, DRAIN, |_, steps| {
                steps.run(INVENTORY_BYTES, spt_bin::participant::prepare)
            }) => Some(outcome),
        }
    });
    // Dropping the supervisor signals the engine. Also bound shutdown when
    // a signal interrupts an active step or a blocking task misses drain.
    let Some(result) = result else {
        runtime.shutdown_timeout(DRAIN);
        return Err(failure("worker interrupted".into()));
    };
    runtime.shutdown_background();
    let reason = match result {
        Ok(Stop::Cancelled) => return Ok(()),
        Ok(Stop::LeaseExpired) => "worker lease expired",
        Ok(Stop::OpenTimeout) => "worker session opening timed out",
        Ok(Stop::PipeClosed) => "worker launch pipe closed",
        Err(e) => e,
    };
    Err(failure(reason.into()))
}
