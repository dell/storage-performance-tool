//! `spt run delete` around its measured step: the user's list before it, and
//! the objects that it has left after it.
use super::{
    Outcome, failure,
    verification::{self, Until},
};
use spt_cli::{
    Run,
    delete::Supplied,
    verification::{INPUT, STAGER},
};
use spt_core::OpType;
use spt_integrity::{
    Completion, Counts, Error, Items, Manifest, Producer, Record, Sealed, publish::Staged, select,
};
use std::{
    collections::HashSet,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::Instant,
};

/// More buckets are not counted.
const MAX_BUCKETS: usize = 1024;

/// A copy of the user's list, until the run is over. The step keeps its own.
pub struct Input([PathBuf; 2]);

impl Drop for Input {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = fs::remove_file(path);
        }
    }
}

/// The buckets of a list, in its order.
#[derive(Default)]
struct Buckets {
    seen: HashSet<String>,
    first: Vec<String>,
    more: bool,
}

impl Buckets {
    fn add(&mut self, name: &str) {
        if self.more || self.seen.contains(name) {
            return;
        }
        if self.seen.len() == MAX_BUCKETS {
            self.more = true;
            return;
        }
        self.seen.insert(name.into());
        if self.first.len() < 3 {
            self.first.push(name.into());
        }
    }

    fn describe(&self) -> String {
        // The names come from a file, so they can be long or have control characters.
        let name = |name: &String| match name.len() {
            0..=64 => format!("{name:?}"),
            _ => format!("{:?}…", &name[..name.floor_char_boundary(64)]),
        };
        let mut text = self.first.iter().map(name).collect::<Vec<_>>().join(", ");
        let n = self.seen.len();
        if self.more {
            text += &format!(", ... (more than {n} buckets)");
        } else if n > self.first.len() {
            text += &format!(", ... ({n} buckets)");
        }
        text
    }
}

/// Copy the list of `--items-file` in canonical form beside the results.
pub fn stage(run: &Run, cancel: &AtomicBool) -> Result<Option<Input>, (u8, String)> {
    let Some(supplied) = run.deletion.as_ref().and_then(|d| d.supplied.as_ref()) else {
        return Ok(None);
    };
    let input = run.output.join(INPUT);
    let files = [Completion::path(&input), input];
    verification::fresh(&files)?;
    let input = Input(files);
    match canonical(supplied, &run.output, &input.0[1], run.id, cancel) {
        Ok(None) => (),
        Ok(Some(source)) => spt_tui::diagnostic(source),
        Err(e) => return Err(failure(format!("cannot use --items-file: {e}"))),
    }
    Ok(Some(input))
}

/// Also describes the source if it is the saved list of a write.
fn canonical(
    supplied: &Supplied,
    root: &Path,
    input: &Path,
    id: i64,
    cancel: &AtomicBool,
) -> Result<Option<String>, Error> {
    let open = || {
        let file = spt_data::open_inventory(&supplied.file).map_err(|e| Error::Io("open it", e))?;
        Items::open(Until::new(file, cancel))
    };
    let mut items = open()?;
    let saved = items.is_saved();
    fs::create_dir_all(root).map_err(|e| Error::Io("create the results directory", e))?;
    let mut staged = Staged::new(root)?;
    let mut buckets = Buckets::default();
    let next = || {
        let Some(record) = items.read()? else {
            return Ok(None);
        };
        if let Some(expected) = &supplied.bucket
            && record.bucket != *expected
        {
            let row = items.row();
            return Err(Error::Invalid(if saved {
                format!(
                    "items file line {row} has a bucket (the first segment of its object name) that does not match --bucket {expected:?}"
                )
            } else {
                format!(
                    "record {row} has the bucket {:?}, which does not match --bucket {expected:?}",
                    record.bucket
                )
            }));
        }
        buckets.add(&record.bucket);
        Ok(Some(record))
    };
    let max = supplied.max.unwrap_or(u64::MAX);
    let out = Sealed::new(staged.file());
    let (sealed, source, unique) = match select(next, root, out, max, cancel) {
        Err(Error::ConflictingSizes(record)) if saved => {
            // A pipe cannot be read again.
            let lines = (supplied.file.is_file().then(open))
                .and_then(|items| two_sizes(items.ok()?, &record));
            return Err(Error::Invalid(match lines {
                Some((a, b)) => {
                    format!("items file lines {a} and {b} give the same object two sizes")
                }
                None => "items file gives one object two sizes on two of its lines".into(),
            }));
        }
        result => result?,
    };
    let refuse = |reason: &str| Err(Error::Invalid(reason.into()));
    if unique == 0 {
        return refuse("DELETE manifest must contain at least one object identity");
    }
    if supplied.batches && buckets.seen.len() > 1 {
        return refuse("it has objects of several buckets; use --delete-batch-size=1");
    }
    let selected = unique.min(max);
    let evidence = sealed.evidence(selected)?;
    staged.create(input)?;
    let counts = Counts {
        source,
        unique,
        ..Counts::all(selected)
    };
    Completion::new(input, &evidence, id, Producer::CliStager, STAGER, counts)?.publish(input)?;
    let rows = if source == 1 { "row" } else { "rows" };
    Ok(saved.then(|| format!("DELETE Source: saved S3 items file (write --save-items), {source} {rows} converted to current-key deletes; buckets: {}", buckets.describe())))
}

/// The first two lines that give this object different sizes.
fn two_sizes<R: std::io::Read>(mut items: Items<R>, object: &Record) -> Option<(u64, u64)> {
    let mut first = None;
    while let Some(record) = items.read().ok()? {
        if (&record.bucket, &record.key) != (&object.bucket, &object.key) {
            continue;
        }
        match first {
            None => first = Some((items.row(), record.size)),
            Some((line, size)) if size != record.size => return Some((line, items.row())),
            Some(_) => (),
        }
    }
    None
}

/// Whether there is no list for the cleanup yet, when the step begins that
/// has to leave it.
pub fn is_clear(run: &Run) -> bool {
    let steps = run.steps.iter().filter(|step| step.best_effort);
    steps
        .filter_map(|step| step.optional.as_ref())
        .all(|list| matches!(list.symlink_metadata(), Err(e) if e.kind() == ErrorKind::NotFound))
}

/// Delete what the measured step has left of the seeded objects. Only a
/// signal during that changes the result of the run. A list that is not the
/// run's `own` could name any object.
pub fn clean_up(
    run: &Run,
    phase: &spt_cli::Step,
    own: bool,
    cancel: &AtomicBool,
    execute: impl FnOnce() -> Outcome,
) -> Outcome {
    if cancel.load(Relaxed) {
        return Ok(());
    }
    let id = phase.id().unwrap_or_default();
    let list = phase.optional.as_deref().unwrap_or(Path::new(""));
    // The completion record of the delete is the last of its files.
    if !own || !list.parent().is_some_and(spt_bin::has_left) {
        let text = "seeded DELETE cleanup skipped, as the delete did not leave its items.csv. The seeded objects can still be there";
        spt_tui::diagnostic(format!("Warning: {id}: {text}"));
        return Ok(());
    }
    let selected = match count(list, cancel) {
        Ok(0) => return Ok(()),
        Ok(rows) => rows,
        // The step finds the same error.
        Err(_) => 0,
    };
    let began = Instant::now();
    let result = execute();
    if result.is_err() && cancel.load(Relaxed) {
        return Err(failure("run cancelled".into()));
    }
    let time = began.elapsed().as_millis();
    let step = run.output.join("log").join(id);
    let totals = verification::totals(&step, OpType::Delete, cancel);
    let (succeeded, failed) = totals
        .as_ref()
        .map_or((0, 0), |totals| (totals.succeeded, totals.failed));
    let problem = match (result, totals) {
        (Err((_, reason)), _) | (Ok(()), Err(reason)) => Some(reason),
        _ if failed > 0 => Some(format!("{failed} objects could not be deleted")),
        _ if succeeded != selected => Some("not every object was deleted".into()),
        _ => None,
    };
    let counts = format!(
        "(selected={selected}, succeeded={succeeded}, failed={failed}); benchmark verdict unchanged"
    );
    spt_tui::diagnostic(match problem {
        None => format!("{id}: seeded DELETE cleanup completed in {time} ms {counts}"),
        Some(reason) => format!(
            "Warning: {id}: seeded DELETE cleanup completed with errors after {time} ms {counts}: {reason}"
        ),
    });
    Ok(())
}

fn count(list: &Path, cancel: &AtomicBool) -> Result<u64, Error> {
    let mut rows = Manifest::new(verification::open(list, cancel)?)?;
    let mut n = 0;
    while rows.read()?.is_some() {
        n += 1;
    }
    Ok(n)
}
