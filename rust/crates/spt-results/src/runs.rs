//! The runs whose results lie side by side in a directory.
use crate::{INDEX, Index, PARAMS, Params, stored, summary::short, text::table};
use std::{fs, io, path::Path, time::SystemTime};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

struct Run {
    at: OffsetDateTime,
    /// Runs can end in the same second.
    changed: SystemTime,
    name: String,
    workload: String,
    state: String,
}

impl Run {
    fn read(root: &Path) -> Option<Self> {
        if !is_run(root) {
            return None;
        }
        // Another run may be writing it, or has left it without an end.
        let params = Params::read(root).ok().flatten().unwrap_or_default();
        let changed = |path: &Path| path.metadata().and_then(|data| data.modified());
        let changed = changed(&root.join(PARAMS)).or_else(|_| changed(root));
        let changed = changed.unwrap_or(SystemTime::UNIX_EPOCH);
        let at = OffsetDateTime::parse(&params.generated_at, &Rfc3339);
        let or_none = |text: String| if text.is_empty() { "-".into() } else { text };
        let verifies = params.verifies();
        let mut state = params.lifecycle.workload.state;
        // The steps of a verification can end well and prove nothing.
        if state == "COMPLETED" && verifies {
            let index = Index::read(root).ok().flatten();
            // That of another run proves nothing either.
            let index = index.filter(|index| index.is_of(params.scenario_params.run_id));
            let proof = index.and_then(|index| index.integrity);
            if proof.is_none_or(|proof| proof.trouble().is_some()) {
                state = "FAILED".into();
            }
        }
        Some(Self {
            changed,
            at: at.unwrap_or_else(|_| changed.into()),
            name: root.file_name()?.to_string_lossy().into_owned(),
            workload: or_none(params.workload_type),
            state: or_none(state),
        })
    }
}

/// Whether a run has left its results in this directory.
pub fn is_run(root: &Path) -> bool {
    let has = |name: &str| root.join(name).is_file();
    has(INDEX)
        || has(PARAMS)
        || stored(root).is_file()
        || Index::look(root, None, &[], []).is_ok_and(|index| !index.steps.is_empty())
}

/// A table of the runs in the directories of `parent`, with the newest first.
/// None if there are none.
pub fn runs(parent: &Path) -> io::Result<Option<String>> {
    let mut runs = Vec::new();
    for entry in fs::read_dir(parent)? {
        runs.extend(Run::read(&entry?.path()));
    }
    runs.sort_by(|a, b| (b.at, b.changed, &b.name).cmp(&(a.at, a.changed, &a.name)));
    let rows: Vec<_> = runs
        .into_iter()
        .map(|run| {
            let at = short(run.at);
            vec![run.name, at, run.workload, run.state]
        })
        .collect();
    let headers = ["Run", "Ended (UTC)", "Workload", "State"];
    Ok((!rows.is_empty()).then(|| table(&headers, headers.len(), &rows)))
}
