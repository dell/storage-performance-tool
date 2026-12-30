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
    use std::{
        os::unix::fs::PermissionsExt,
        sync::{Arc, OnceLock},
        time::Duration,
    };

    const INVENTORY_BYTES: u64 = 64 * 1024 * 1024 * 1024;
    const LEASE: Duration = Duration::from_secs(15);
    let build = super::build();
    if let Some(slice) = slice {
        spt_orchestrator::check_worker_session(&build).map_err(|e| failure(e.into()))?;
        slice.enter(scoped).map_err(|e| failure(e.into()))?;
    }
    // Set a private mask before the first worker thread or file is created.
    rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o077));
    let runtime = super::control()?;
    // Keep the session directory outside the dispatcher. On a drain timeout
    // it must be removed even if the engine thread never returns. Idle verify
    // sessions need no directory.
    let workspace = Arc::new(OnceLock::new());
    let owner = Arc::downgrade(&workspace);
    let result = runtime.block_on(spt_orchestrator::serve_session(
        build,
        LEASE,
        spt_cluster::session::BASE_DRAIN,
        super::signal(),
        move |_, steps| {
            steps
                .with_inspector(super::nic_plan::worker)
                .with_corrupt(spt_bin::damaged)
                .run(INVENTORY_BYTES, move |input, stop| {
                    let path = owner
                        .upgrade()?
                        .get_or_init(|| {
                            tempfile::Builder::new()
                                .prefix("spt-session-")
                                .permissions(std::fs::Permissions::from_mode(0o700))
                                .tempdir_in("/tmp")
                                .ok()
                        })
                        .as_ref()?
                        .path()
                        .to_owned();
                    spt_bin::participant::prepare(input, stop, &path)
                })
        },
    ));
    // The supervisor already bounded cooperative drain, including on SIGTERM.
    runtime.shutdown_background();
    if let Some(Some(dir)) = Arc::into_inner(workspace).and_then(OnceLock::into_inner) {
        dir.close()
            .map_err(|_| failure("cannot remove worker workspace".into()))?;
    }
    let reason = match result {
        Ok(Stop::Cancelled) => return Ok(()),
        Ok(Stop::LeaseExpired) => "worker lease expired",
        Ok(Stop::OpenTimeout) => "worker session opening timed out",
        Ok(Stop::PipeClosed) => "worker launch pipe closed",
        Err(e) => e,
    };
    Err(failure(reason.into()))
}
