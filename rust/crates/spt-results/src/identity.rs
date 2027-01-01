//! `engine.info.json`, which says what program each host of a run had.
use crate::{ENGINES, Index, PARAMS, Params, regular, text::plural};
use serde::{Deserialize, Serialize};
use std::path::Path;

const COLLECTED: &str = "collected";
const CONSISTENT: &str = "consistent";
const MISMATCH: &str = "mismatch";

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Identity {
    pub schema_version: u32,
    pub run_id: i64,
    pub generated_at: String,
    pub consistency: Consistency,
    pub builds: Vec<Build>,
    pub participants: Vec<Node>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Consistency {
    pub status: String,
    pub forced: bool,
    pub reason: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Build {
    pub build_id: String,
    pub product: String,
    pub version: String,
    pub revision: String,
    pub build_time: String,
    pub development: bool,
    pub source_dirty: Option<bool>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Node {
    pub node_id: String,
    pub role: String,
    pub collection_status: String,
    pub reported_schema_version: u32,
    pub build_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub reason: String,
}

/// The revision of a program as people write it.
pub(crate) fn short(revision: &str) -> &str {
    let revision = revision.trim();
    revision.get(..12).unwrap_or(revision)
}

fn named(version: &str, revision: &str) -> String {
    match (version.trim(), short(revision)) {
        ("", "") => "unknown".into(),
        ("", revision) => format!("unknown ({revision})"),
        (version, "") => version.into(),
        (version, revision) => format!("{version} ({revision})"),
    }
}

impl Identity {
    /// That of a run on hosts that all have the same program, as a worker with
    /// another one is refused. Without hosts it is the program itself.
    pub fn same(
        run_id: i64,
        generated_at: String,
        schema: u32,
        build: Build,
        hosts: &[String],
    ) -> Self {
        let node = |name: &str, role: &str| Node {
            node_id: name.into(),
            role: role.into(),
            collection_status: COLLECTED.into(),
            reported_schema_version: schema,
            build_id: build.build_id.clone(),
            reason: String::new(),
        };
        let participants: Vec<_> = match hosts {
            [] => vec![node("localhost", "standalone")],
            [entry, workers @ ..] => {
                let workers = workers.iter().map(|name| node(name, "worker"));
                [node(entry, "entry")].into_iter().chain(workers).collect()
            }
        };
        let count = participants.len();
        Self {
            schema_version: 1,
            run_id,
            generated_at,
            consistency: Consistency {
                status: CONSISTENT.into(),
                forced: false,
                reason: format!(
                    "all {count} participants reported consistent engine build identity fields"
                ),
            },
            builds: vec![build],
            participants,
        }
    }

    pub fn status(&self) -> &str {
        &self.consistency.status
    }

    /// Whether all participants have said that they are the same program.
    fn proves_it(&self) -> bool {
        let [build] = &self.builds[..] else {
            return false;
        };
        let empty = |text: &str| text.trim().is_empty();
        if empty(&build.build_id) || empty(&build.version) && empty(&build.revision) {
            return false;
        }
        let same =
            |node: &Node| node.collection_status == COLLECTED && node.build_id == build.build_id;
        !self.participants.is_empty() && self.participants.iter().all(same)
    }

    /// None if the run has recorded no identity.
    pub(crate) fn read(
        root: &Path,
        index: &Index,
        params: &Params,
    ) -> Option<Result<Self, String>> {
        let listed = index.run_files.iter().any(|file| file.name == ENGINES);
        if params.engine_info_file.is_empty() && !listed {
            return None;
        }
        let path = regular(root, ENGINES).filter(|_| listed);
        let Some(path) = path else {
            return Some(Err(format!("{ENGINES} is missing")));
        };
        let found = crate::read(&path).map_err(|e| e.to_string());
        let found = found.and_then(|text| serde_json::from_slice(&text).map_err(|e| e.to_string()));
        let found: Result<Self, _> = found.map_err(|e| format!("{ENGINES} is not valid ({e})"));
        let expected = params.scenario_params.run_id;
        Some(found.and_then(|one| {
            if one.run_id != expected && expected != 0 {
                return Err(format!("{ENGINES} belongs to another run"));
            }
            if one.status() == CONSISTENT && !one.proves_it() {
                return Err(format!(
                    "{ENGINES} is not valid (its participants do not agree)"
                ));
            }
            let recorded = &params.engine_consistency;
            if !recorded.is_empty() && recorded != one.status() {
                return Err(format!("{ENGINES} disagrees with {PARAMS}"));
            }
            Ok(one)
        }))
    }

    /// What a report says about the programs that did the work, and what its
    /// reader has to know.
    pub(crate) fn describe(&self) -> (String, Vec<String>) {
        let count = self.participants.len() as u64;
        let nodes = format!("{count} {}", plural(count, "participant", "participants"));
        let build = self.builds.first();
        let build = build.map(|build| named(&build.version, &build.revision));
        let status = self.status();
        let line = match build {
            Some(build) if status == CONSISTENT => {
                format!("{build}, {nodes}, consistency verified")
            }
            _ if status == MISMATCH => format!("{status}, {nodes}"),
            build => format!(
                "{}, {nodes}, consistency {status}",
                build.as_deref().unwrap_or("unavailable")
            ),
        };
        let mut notes = Vec::new();
        if status == MISMATCH && self.consistency.forced {
            notes.push("WARNING: PERFORMANCE RESULTS COMBINE DIFFERENT ENGINE BUILDS".into());
            notes.extend(self.builds.iter().map(|build| {
                let of = |node: &&Node| node.build_id == build.build_id;
                let count = self.participants.iter().filter(of).count() as u64;
                let nodes = plural(count, "node", "nodes");
                format!(
                    "{}, {count} {nodes}",
                    named(&build.version, &build.revision)
                )
            }));
        } else if status != CONSISTENT && status != MISMATCH {
            let odd = self
                .participants
                .iter()
                .filter(|node| node.collection_status != COLLECTED);
            let odd = odd.map(
                |Node {
                     node_id,
                     collection_status,
                     reason,
                     ..
                 }| {
                    let reason = if reason.is_empty() {
                        String::new()
                    } else {
                        format!(" ({reason})")
                    };
                    format!("{node_id}={collection_status}{reason}")
                },
            );
            let mut odd = odd.collect::<Vec<_>>().join(", ");
            if odd.is_empty() {
                odd = "nobody knows all builds".into();
            }
            notes.push(format!("WARNING: Engine identity indeterminate: {odd}"));
        }
        (line, notes)
    }
}

/// The program that has started the run.
pub(crate) fn launcher(params: &Params) -> String {
    let cli = &params.cli;
    if cli.version.trim().is_empty() && cli.revision.trim().is_empty() {
        return "unavailable (not recorded)".into();
    }
    named(&cli.version, &cli.revision)
}
