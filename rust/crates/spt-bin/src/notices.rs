//! What a user should know before a run.
use spt_bin::Scenario;
use spt_cli::Run;

/// Engine overrides outrank the driver selection. Report that before a long
/// run rather than after it.
pub fn before(scenario: &Scenario, run: &Run) {
    let plain = |step: &spt_cli::Step| {
        scenario
            .resolve(
                &step.class,
                std::slice::from_ref(&step.overlay),
                &step.loads,
            )
            .is_ok_and(|step| {
                step.each()
                    .iter()
                    .all(|load| !spt_core::uses_rdma(load.values()))
            })
    };
    if run.rdma && run.steps.iter().any(plain) {
        warn("S3-RDMA is disabled by an engine override. Payloads use HTTP".into());
    }
    if run
        .verification
        .as_ref()
        .is_some_and(|v| v.reader.is_none())
    {
        spt_tui::diagnostic(
            "Integrity notice: verification readback is deferred; preserve written.csv for later read-verify campaigns.".into(),
        );
    }
}

fn warn(text: String) {
    spt_tui::diagnostic(format!("Warning: {text}"));
}
