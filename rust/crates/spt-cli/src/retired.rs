//! Options of v5 that are about its containers, its Java processes or its own
//! log. Scripts that still have them go on if nothing else depends on them.
use super::args::boolean;
use std::ffi::OsString;

#[derive(clap::Args, Default)]
pub(super) struct RetiredFlags {
    #[arg(long, hide = true)]
    spt_image: Option<OsString>,
    #[arg(long, hide = true)]
    skip_image_pull: Option<bool>,
    #[arg(long, hide = true)]
    network_mode: Option<OsString>,
    #[arg(long, hide = true)]
    attach_existing: Option<bool>,
    #[arg(long, hide = true)]
    force: Option<bool>,
    #[arg(long, hide = true)]
    force_cleanup: Option<bool>,
    #[arg(long, hide = true)]
    service_threads: Option<OsString>,
    #[arg(long, hide = true)]
    rmi_port_start: Option<OsString>,
    #[arg(long, hide = true)]
    rmi_port_count: Option<OsString>,
    #[arg(long, hide = true)]
    rmi_registry_port: Option<OsString>,
    #[arg(long, hide = true)]
    shutdown_on_complete: Option<bool>,
    #[arg(long, hide = true)]
    shutdown_linger: Option<OsString>,
    #[arg(long, hide = true)]
    auto_results_debug: Option<bool>,
    #[arg(long, hide = true)]
    create_prefix: Option<bool>,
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
        if self.spt_image.is_some()
            || self.skip_image_pull == Some(true)
            || self.network_mode.is_some()
        {
            return Err(
                "SPT v6 runs natively. Remove --spt-image, --skip-image-pull and --network-mode"
                    .into(),
            );
        }
        if self.attach_existing == Some(true) {
            return Err("native workers require a private launch, remove --attach-existing".into());
        }
        let given = [
            (self.skip_image_pull.is_some(), "--skip-image-pull"),
            (self.attach_existing.is_some(), "--attach-existing"),
            (self.force.is_some(), "--force"),
            (self.force_cleanup.is_some(), "--force-cleanup"),
            (self.service_threads.is_some(), "--service-threads"),
            (self.rmi_port_start.is_some(), "--rmi-port-start"),
            (self.rmi_port_count.is_some(), "--rmi-port-count"),
            (self.rmi_registry_port.is_some(), "--rmi-registry-port"),
            (
                self.shutdown_on_complete.is_some(),
                "--shutdown-on-complete",
            ),
            (self.shutdown_linger.is_some(), "--shutdown-linger"),
            (self.auto_results_debug.is_some(), "--auto-results-debug"),
            (self.create_prefix.is_some(), "--create-prefix"),
        ];
        let given = given.iter().filter(|(given, _)| *given);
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
pub fn without_log(args: &mut Vec<String>) -> Result<Option<String>, String> {
    const LOG: [(&str, bool); 4] = [
        ("--debug", false),
        ("--log-append", false),
        ("--log-level", true),
        ("--log-file", true),
    ];
    let mut found = Vec::new();
    let mut given = std::mem::take(args).into_iter();
    while let Some(arg) = given.next() {
        if arg == "--" {
            args.push(arg);
            break;
        }
        let (name, value) = arg.split_once('=').unzip();
        let name = name.unwrap_or(&arg);
        let Some((name, needs)) = LOG.iter().find(|(known, _)| *known == name) else {
            args.push(arg);
            continue;
        };
        let valid = |value: &str| match *name {
            "--log-level" => ["debug", "info", "warn", "error"].contains(&value),
            "--log-file" => !value.is_empty(),
            _ => boolean(value).is_ok(),
        };
        // Never take another option for the value of this one.
        let apart = |value: &String| value == "-" || !value.starts_with('-');
        let valid = match value {
            Some(value) => valid(value),
            None => {
                !needs
                    || given
                        .next()
                        .filter(apart)
                        .is_some_and(|value| valid(&value))
            }
        };
        if !valid {
            return Err(format!("invalid or missing value for {name}"));
        }
        if !found.contains(name) {
            found.push(*name);
        }
    }
    args.extend(given);
    Ok(warning(&found))
}

#[test]
fn options_of_the_log_never_hide_others() {
    let take = |line: &str| {
        let mut args: Vec<_> = line.split(' ').map(str::to_owned).collect();
        without_log(&mut args).map(|warning| (args.join(" "), warning))
    };
    let all = "--debug --log-level debug run mock --log-file=a --log-append --debug=false -n 1";
    let warning = warning(&["--debug", "--log-level", "--log-file", "--log-append"]);
    assert_eq!(take(all), Ok(("run mock -n 1".into(), warning)));
    for (line, left) in [
        ("--debug run mock", "run mock"),
        ("--log-level debug run --log-file=a mock", "run mock"),
        ("run --debug=F --log-append mock", "run mock"),
        ("run mock", "run mock"),
        ("run --log-file - mock", "run mock"),
        ("run -- --debug", "run -- --debug"),
    ] {
        let (rest, warning) = take(line).expect(line);
        assert_eq!((&*rest, warning.is_some()), (left, line != left));
    }
    for line in [
        "run mock --log-file --generate-only",
        "run mock --log-level",
        "run mock --log-level=",
        "run mock --log-level -n 5",
        "run mock --log-level=wibble",
        "run mock --log-level wibble",
        "run --log-file  mock",
        "run mock --debug=bogus",
    ] {
        assert!(take(line).is_err(), "{line}");
    }
}
