//! `index.json`, which names the files of a run and says what a verification
//! proved.
use crate::{Params, read, regular, settings::Settings, text::plural};
use serde::{Deserialize, Deserializer, Serialize};
use std::{
    collections::BTreeSet,
    fs, io,
    path::{Path, PathBuf},
    time::SystemTime,
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

/// The engine writes it into the directory of a step before anything else.
const BUILD: &str = "engine.build.json";
const OK: &str = "ok";

/// v5 writes `null` for an empty list.
pub(crate) fn lenient<'de, D, T>(source: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::deserialize(source)?.unwrap_or_default())
}

fn is_zero(number: &i64) -> bool {
    *number == 0
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Index {
    /// Zero if it is not known. v5 does not say it.
    #[serde(skip_serializing_if = "is_zero")]
    pub run_id: i64,
    pub output_dir: String,
    pub generated_at: String,
    /// In the order in which they started.
    #[serde(deserialize_with = "lenient")]
    pub steps: Vec<StepFiles>,
    #[serde(deserialize_with = "lenient")]
    pub run_files: Vec<File>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub integrity: Option<Integrity>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct StepFiles {
    pub step_id: String,
    pub completed_at: String,
    #[serde(deserialize_with = "lenient")]
    pub files: Vec<File>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct File {
    /// From the results directory, with `/`.
    pub name: String,
    pub size: u64,
    pub status: String,
    pub modified: String,
    pub content_type: String,
}

/// The outcome of a verification.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Integrity {
    pub complete: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finalization_error: Option<String>,
    pub selection_counts_valid: bool,
    pub selection_source_count: u64,
    pub selection_unique_count: u64,
    pub selection_count: u64,
    pub excluded_delete_marker_count: u64,
    pub verification_attempted_count: u64,
    pub verification_deferred: bool,
    pub verified_count: u64,
    pub corrupt_count: u64,
    pub remaining_count: u64,
    pub empty_selection: bool,
    pub empty_allowed: bool,
    pub digest_performance: Digests,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Digests {
    pub objects: u64,
    pub bytes: u64,
    pub hash_worker_seconds: f64,
    pub mean_worker_hash_mib_per_second: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_write_delay_seconds_max_node: Option<f64>,
    pub additional_payload_passes: u64,
    #[serde(deserialize_with = "lenient")]
    pub phases: Vec<PhaseDigests>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PhaseDigests {
    pub phase: String,
    pub objects: u64,
    pub bytes: u64,
    pub hash_worker_seconds: f64,
    pub mean_worker_hash_mib_per_second: f64,
    pub additional_payload_passes: u64,
}

/// As the files of a run have it.
pub fn stamp(time: SystemTime) -> String {
    let time = OffsetDateTime::from(time).truncate_to_second();
    time.format(&Rfc3339).unwrap_or_default()
}

fn content_type(name: &str) -> &'static str {
    match name.rsplit_once('.').map(|(_, kind)| kind) {
        Some("csv") => "text/csv",
        Some("json") => "application/json",
        Some("yaml") => "application/yaml",
        Some("xml") => "application/xml",
        _ => "text/plain",
    }
}

impl File {
    fn describe(name: String, path: &Path) -> Option<(Self, SystemTime)> {
        let data = path.metadata().ok().filter(|data| data.is_file())?;
        let modified = data.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let file = Self {
            size: data.len(),
            status: OK.into(),
            modified: stamp(modified),
            content_type: content_type(&name).into(),
            name,
        };
        Some((file, modified))
    }
}

impl StepFiles {
    /// The name that a file of this step has in each layout.
    pub(crate) fn plain<'a>(&self, name: &'a str) -> Option<&'a str> {
        let apart = || {
            name.strip_prefix("log/")?
                .strip_prefix(&*self.step_id)?
                .strip_prefix('/')
        };
        let beside = || name.strip_prefix(&*self.step_id)?.strip_prefix('.');
        apart().or_else(beside)
    }

    /// The names of its files as they are in the index and without the step.
    pub(crate) fn names(&self) -> impl Iterator<Item = (&str, &str)> {
        let there = self.files.iter().filter(|file| file.status == OK);
        there.filter_map(|file| Some((&*file.name, self.plain(&file.name)?)))
    }

    /// The names of those that the run has missed.
    pub(crate) fn absent(&self) -> impl Iterator<Item = &str> {
        let absent = self.files.iter().filter(|file| file.status != OK);
        absent.filter_map(|file| self.plain(&file.name))
    }

    pub(crate) fn find(&self, root: &Path, name: &str) -> Option<PathBuf> {
        let (path, _) = self.names().find(|(_, plain)| *plain == name)?;
        regular(root, path)
    }

    /// What is there of a step, and since when.
    fn look(root: &Path, id: &str) -> io::Result<(Option<SystemTime>, Self)> {
        let dir = root.join("log").join(id);
        let mut files = Vec::new();
        let mut first = None::<SystemTime>;
        let mut last = SystemTime::UNIX_EPOCH;
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = format!("log/{id}/{}", entry.file_name().to_string_lossy());
            if let Some((file, modified)) = File::describe(name, &entry.path()) {
                files.push(file);
                first = Some(first.map_or(modified, |first| first.min(modified)));
                last = last.max(modified);
            }
        }
        files.sort_by(|a, b| a.name.cmp(&b.name));
        let step = Self {
            step_id: id.into(),
            completed_at: stamp(last),
            files,
        };
        Ok((first, step))
    }
}

impl Integrity {
    /// Why the verification has not proved what it should, if it has not.
    pub(crate) fn trouble(&self) -> Option<String> {
        let (corrupt, left) = (self.corrupt_count, self.remaining_count);
        Some(if corrupt > 0 {
            format!(
                "{corrupt} {} corrupt",
                plural(corrupt, "object is", "objects are")
            )
        } else if let Some(error) = &self.finalization_error {
            error.clone()
        } else if !self.complete {
            "it was not finished".into()
        } else if left > 0 {
            format!(
                "{left} {} not verified",
                plural(left, "object is", "objects are")
            )
        } else if self.empty_selection && !self.empty_allowed {
            "it had no objects".into()
        } else {
            return None;
        })
    }
}

impl Index {
    /// The steps that an engine has left below `root`, of one run or of all.
    /// `known` are IDs of steps that belong to the run, whatever its files
    /// say, and `names` the files that it can have beside them.
    pub fn look(
        root: &Path,
        run: Option<i64>,
        known: &[String],
        names: impl IntoIterator<Item = String>,
    ) -> io::Result<Self> {
        let mut steps = Vec::new();
        let entries = match fs::read_dir(root.join("log")) {
            Ok(entries) => Some(entries),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        for entry in entries.into_iter().flatten() {
            let entry = entry?;
            let id = entry.file_name().to_string_lossy().into_owned();
            let own = || {
                // Loads with an ID of their own have a directory without it.
                let other =
                    |run| Settings::read(&entry.path().join("config.yaml")).run != Some(run);
                entry.path().join(BUILD).is_file() && !run.is_some_and(other)
            };
            if known.contains(&id) || own() {
                steps.push(StepFiles::look(root, &id)?);
            }
        }
        steps.sort_by(|(at, a), (then, b)| (at, &a.step_id).cmp(&(then, &b.step_id)));
        let found = |name: String| {
            let path = root.join(&name);
            Some(File::describe(name, &path)?.0)
        };
        Ok(Self {
            run_id: run.unwrap_or(0),
            output_dir: root.to_string_lossy().into_owned(),
            generated_at: stamp(SystemTime::now()),
            steps: steps.into_iter().map(|(_, step)| step).collect(),
            run_files: names.into_iter().filter_map(found).collect(),
            integrity: None,
        })
    }

    /// That of a results directory, if it has one.
    pub fn read(root: &Path) -> Result<Option<Self>, String> {
        match read(&root.join(super::INDEX)) {
            Ok(text) => serde_json::from_slice(&text)
                .map(Some)
                .map_err(|e| format!("{} is not valid ({e})", super::INDEX)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("cannot read {} ({e})", super::INDEX)),
        }
    }

    /// Whether it can be that of this run. v5 does not say whose it is.
    pub(crate) fn is_of(&self, run: i64) -> bool {
        self.run_id == 0 || run == 0 || self.run_id == run
    }

    /// The index of a run, or what is there if it has left none of its own.
    /// Also says what its reader has to know about it.
    pub(crate) fn of(
        root: &Path,
        params: Option<&Params>,
    ) -> Result<(Self, Option<String>), String> {
        let run = params.map(|params| params.scenario_params.run_id);
        let run = run.filter(|run| *run != 0);
        let mut note = None;
        if let Some(index) = Self::read(root)? {
            if index.is_of(run.unwrap_or(0)) {
                return Ok((index, None));
            }
            note = Some(format!("{} belongs to another run", super::INDEX));
        }
        let known = params.map_or(&[][..], |params| &params.expected_step_ids);
        let index = Self::look(root, run, known, [super::ENGINES.to_owned()])
            .map_err(|e| format!("cannot read the results directory ({e})"))?;
        if run.is_none() {
            let of = |step: &StepFiles| Settings::read(&step.find(root, "config.yaml")?).run;
            let runs: BTreeSet<_> = index.steps.iter().filter_map(of).collect();
            if runs.len() > 1 {
                note = Some(format!("these are the steps of {} runs", runs.len()));
            }
        }
        Ok((index, note))
    }
}
