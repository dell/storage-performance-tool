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
    use std::{sync::atomic::Ordering, time::Duration};

    const LEASE: Duration = Duration::from_secs(15);
    const DRAIN: Duration = Duration::from_secs(30);
    let build = super::build();
    if let Some(slice) = slice {
        spt_orchestrator::check_worker_session(&build).map_err(|e| failure(e.into()))?;
        slice.enter(scoped).map_err(|e| failure(e.into()))?;
    }
    let result = super::control()?.block_on(spt_orchestrator::serve_session(
        build,
        LEASE,
        DRAIN,
        |stop| async move {
            // The control session owns admission. There are no step RPCs yet.
            while !stop.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        },
    ));
    let reason = match result {
        Ok(Stop::Cancelled) => return Ok(()),
        Ok(Stop::LeaseExpired) => "worker lease expired",
        Ok(Stop::OpenTimeout) => "worker session opening timed out",
        Ok(Stop::PipeClosed) => "worker launch pipe closed",
        Err(e) => e,
    };
    Err(failure(reason.into()))
}
