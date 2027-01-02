//! Options of v5 that are about its containers, its Java processes or its own
//! log. Scripts that still have them go on if nothing else depends on them.
use clap::ArgAction;
use std::ffi::OsString;

#[derive(clap::Args, Default)]
pub(super) struct RetiredFlags {
    #[arg(long, hide = true)]
    spt_image: Option<OsString>,
    #[arg(long, hide = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    skip_image_pull: Option<OsString>,
    #[arg(long, hide = true)]
    network_mode: Option<OsString>,
    #[arg(long, hide = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    attach_existing: Option<OsString>,
    #[arg(long, hide = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    force: Option<OsString>,
    #[arg(long, hide = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    force_cleanup: Option<OsString>,
    #[arg(long, hide = true)]
    service_threads: Option<OsString>,
    #[arg(long, hide = true)]
    rmi_port_start: Option<OsString>,
    #[arg(long, hide = true)]
    rmi_port_count: Option<OsString>,
    #[arg(long, hide = true)]
    rmi_registry_port: Option<OsString>,
    #[arg(long, hide = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    shutdown_on_complete: Option<OsString>,
    #[arg(long, hide = true)]
    shutdown_linger: Option<OsString>,
    #[arg(long, hide = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    auto_results_debug: Option<OsString>,
    #[arg(long, hide = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    create_prefix: Option<OsString>,
}

/// The identifiers of these options.
pub(super) const NAMES: [&str; 14] = [
    "spt_image",
    "skip_image_pull",
    "network_mode",
    "attach_existing",
    "force",
    "force_cleanup",
    "service_threads",
    "rmi_port_start",
    "rmi_port_count",
    "rmi_registry_port",
    "shutdown_on_complete",
    "shutdown_linger",
    "auto_results_debug",
    "create_prefix",
];

impl RetiredFlags {
    /// Refuse what asks for something else than SPT does now. Returns the
    /// warning about the rest, which has no effect.
    pub fn check(&self) -> Result<Option<String>, String> {
        if self.spt_image.is_some() || self.skip_image_pull.is_some() || self.network_mode.is_some()
        {
            return Err(
                "SPT v6 runs natively. Remove --spt-image, --skip-image-pull and --network-mode"
                    .into(),
            );
        }
        if self.attach_existing.as_ref().is_some_and(|v| v != "false") {
            return Err("native workers require a private launch, remove --attach-existing".into());
        }
        let given = [
            (&self.attach_existing, "--attach-existing"),
            (&self.force, "--force"),
            (&self.force_cleanup, "--force-cleanup"),
            (&self.service_threads, "--service-threads"),
            (&self.rmi_port_start, "--rmi-port-start"),
            (&self.rmi_port_count, "--rmi-port-count"),
            (&self.rmi_registry_port, "--rmi-registry-port"),
            (&self.shutdown_on_complete, "--shutdown-on-complete"),
            (&self.shutdown_linger, "--shutdown-linger"),
            (&self.auto_results_debug, "--auto-results-debug"),
            (&self.create_prefix, "--create-prefix"),
        ];
        let given = given.iter().filter(|(value, _)| value.is_some());
        let given: Vec<_> = given.map(|(_, name)| *name).collect();
        Ok(warning(&given))
    }
}

pub(super) fn warning(given: &[&str]) -> Option<String> {
    let all = given.join(", ");
    (!given.is_empty()).then(|| format!("ignoring {all}, which SPT v6 has no use for"))
}

/// Take the options about the log of v5 out of a command line. They belong to
/// all of its commands and can come before the name of one. Returns a warning
/// if there was any.
pub fn without_log(args: &mut Vec<String>) -> Option<String> {
    const LOG: [(&str, bool); 4] = [
        ("--debug", false),
        ("--log-append", false),
        ("--log-level", true),
        ("--log-file", true),
    ];
    let mut found = Vec::new();
    let mut given = std::mem::take(args).into_iter();
    while let Some(arg) = given.next() {
        let (name, value) = arg.split_once('=').unzip();
        let name = name.unwrap_or(&arg);
        let Some((name, needs)) = LOG.iter().find(|(known, _)| *known == name) else {
            args.push(arg);
            continue;
        };
        if *needs && value.is_none() {
            given.next();
        }
        if !found.contains(name) {
            found.push(*name);
        }
    }
    warning(&found)
}
