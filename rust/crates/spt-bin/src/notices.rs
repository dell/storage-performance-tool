//! Tell the user when a run that selected S3-RDMA did not use it. The step
//! still succeeds, so its numbers could be taken for RDMA results.
use spt_bin::Scenario;
use spt_cli::Run;
use std::path::Path;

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

/// As in v5, for each step that tried to move payloads. A DELETE, a STAT and
/// a LIST have none.
pub fn after(run: &Run) {
    if !run.rdma {
        return;
    }
    for step in &run.steps {
        let op = &step.overlay["load"]["op"];
        let bare = op["type"] == "list"
            || (step.class == "MixedLoad"
                && op["weights"]["get"] == 0
                && op["weights"]["put"] == 0);
        if bare || step.class == "DeleteLoad" {
            continue;
        }
        let Some(id) = step.id() else {
            continue;
        };
        if unused(&run.output.join("log").join(id)) {
            warn(format!(
                "{id}: the S3-RDMA driver ran and no payload moved over RDMA"
            ));
        }
    }
}

fn warn(text: String) {
    spt_tui::diagnostic(format!("Warning: {text}"));
}

/// Whether the step's paths tried payloads and none of them used RDMA. Plain
/// S3 leaves the transport columns empty.
fn unused(step: &Path) -> bool {
    let Ok(files) = step.read_dir() else {
        return false;
    };
    let mut attempts = 0;
    for file in files.flatten() {
        let name = file.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with("nic.paths.") || !name.ends_with(".csv") {
            continue;
        }
        let rows = csv::Reader::from_path(file.path())
            .into_iter()
            .flat_map(|reader| reader.into_records().flatten());
        for row in rows.filter(|row| row.get(5) == Some("end")) {
            let number = |i| row.get(i).and_then(|cell| cell.parse::<u64>().ok());
            match number(25) {
                Some(0) => attempts += number(18).unwrap_or(0) + number(19).unwrap_or(0),
                Some(_) => return false,
                None => {}
            }
        }
    }
    attempts > 0
}

#[test]
fn only_attempted_payloads_without_any_rdma_are_reported() {
    let header = "schema_version,engine_run_id,step_id,worker_id,context_index,row,interface,ipv4,rdma_device,rdma_port,gid_index,numa_node,shared_port,permit_share,endpoint,endpoint_ip,endpoint_port,attempts,succeeded,failed,interrupted,unresolved,bytes,complete,missing_contexts,rdma_succeeded,http_succeeded,pool_created,pool_hits,pool_exhausted,pool_unpooled,pool_prewarmed";
    for (workers, expected) in [
        (&["3,2,1,0,0,9,true,,0,2"][..], true),
        (&["3,2,1,0,0,9,true,,1,1"], false),
        (&["3,2,1,0,0,9,true,,0,2", "1,1,0,0,0,9,true,,1,0"], false),
        (&["1,0,1,0,0,0,true,,0,0"], true),
        (&["0,0,0,0,0,0,true,,0,0"], false),
        (&["3,2,1,0,0,9,true,,,"], false),
        (&[], false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        for (i, end) in workers.iter().enumerate() {
            let text = format!("{header}\n2,1,s,{i},,end,,,,,,,,,,,,{end},,,,,\n");
            std::fs::write(dir.path().join(format!("nic.paths.node-00{i}.csv")), text).unwrap();
        }
        assert_eq!(unused(dir.path()), expected, "{workers:?}");
    }
}
