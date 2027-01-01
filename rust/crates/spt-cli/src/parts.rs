//! `--part-size`: store and read larger objects in parts of this size.
use crate::{Workload, args::Environment};
use serde_json::{Value, json};
use spt_core::size::parse_cli;

const FLAG: &str = "--part-size";
const VARIABLE: &str = "SPT_PART_SIZE";
/// The setting that an engine override can give to the phases of any run.
const THRESHOLD: &str = "--item-data-ranges-threshold=";

#[derive(clap::Args)]
pub(super) struct PartFlags {
    /// Store and read larger objects in parts of this size, e.g. 64MiB (SPT_PART_SIZE).
    #[arg(long, value_name = "SIZE")]
    pub part_size: Option<String>,
    /// Objects that can be under way in parts at once (default 0, no limit).
    #[arg(long, value_name = "N", value_parser = limit())]
    pub mpu_concurrent_objects: Option<u32>,
    /// Parts of one object that can be under way at once (default 0, no limit).
    #[arg(long, value_name = "N", value_parser = limit())]
    pub mpu_concurrent_parts: Option<u32>,
}

fn limit() -> clap::builder::RangedI64ValueParser<u32> {
    clap::value_parser!(u32).range(..=i64::from(i32::MAX))
}

/// What the run asks for, which not every workload does.
#[derive(Default)]
pub(super) struct Parts {
    /// Of the phases that store or read objects in parts.
    pub size: Option<String>,
    /// As far as anybody knows, some objects are larger than that.
    pub apart: bool,
    /// Ranges of objects cannot be in parts. This is also set if the run
    /// ignores the flag.
    pub conflicts: bool,
    limits: [u32; 2],
}

/// How a run does without the parts.
pub(super) struct Whole {
    /// What the message calls it.
    pub run: String,
    pub effect: String,
}

impl PartFlags {
    pub fn is_given(&self) -> bool {
        self.part_size.is_some()
            || self.mpu_concurrent_objects.is_some()
            || self.mpu_concurrent_parts.is_some()
    }

    /// `whole` is set for a run that does not use a part size. `objects` is
    /// the size of its objects, and whether the user has given it.
    pub fn resolve(
        &self,
        env: &Environment,
        whole: Option<Whole>,
        objects: (&str, bool),
        overrides: &[String],
        warnings: &mut Vec<String>,
    ) -> Result<Parts, String> {
        let typed = self.part_size.as_deref();
        let (size, source) = match typed {
            Some(size) => (size.trim(), format!("{FLAG} ")),
            None => (
                env.get(VARIABLE).unwrap_or_default(),
                format!("{VARIABLE}="),
            ),
        };
        let limits = [
            ("--mpu-concurrent-objects", self.mpu_concurrent_objects),
            ("--mpu-concurrent-parts", self.mpu_concurrent_parts),
        ]
        .map(|(flag, limit)| (flag, limit.unwrap_or_default()));
        let given = || limits.iter().filter(|(_, limit)| *limit > 0);
        if size.is_empty() {
            return match given().next() {
                Some((flag, _)) => Err(format!(
                    "{flag} can only be used when {FLAG} or {VARIABLE} is set"
                )),
                None => Ok(Parts::default()),
            };
        }
        let bytes = parse_cli(size).filter(|bytes| *bytes > 0).ok_or_else(|| {
            format!("invalid {FLAG} ({VARIABLE}). Use a positive size such as 64MiB")
        })?;
        let mut parts = Parts {
            size: None,
            apart: false,
            conflicts: typed.is_some() || whole.is_none(),
            limits: limits.map(|(_, limit)| limit),
        };
        // Its value may be meant for other runs.
        let (object_size, known) = objects;
        let small = parse_cli(object_size).is_some_and(|size| size <= bytes);
        if small && known && parts.conflicts {
            return Err(format!(
                "{FLAG} ({size}) must be smaller than --object-size ({object_size})"
            ));
        }
        let Some(Whole { run, effect }) = whole else {
            if small {
                warnings.push(format!(
                    "no object is in parts of {size}, as all of them have {object_size}"
                ));
            }
            parts.size = Some(size.to_owned());
            parts.apart = !small;
            return Ok(parts);
        };
        let mut names = vec![format!("{source}{size}")];
        let replaced = overrides.iter().any(|arg| arg.starts_with(THRESHOLD));
        let effect = if replaced {
            "the engine override of item.data.ranges.threshold applies instead"
        } else {
            names.extend(given().map(|(flag, _)| (*flag).to_owned()));
            parts.limits = [0; 2];
            &effect
        };
        let last = names.pop().unwrap_or_default();
        let names = match names.is_empty() {
            true => last,
            false => format!("{} and {last}", names.join(", ")),
        };
        warnings.push(format!("{run} ignores {names}: {effect}"));
        Ok(parts)
    }
}

impl Parts {
    /// Add the limits to the settings of all phases.
    pub fn limit(&self, shared: &mut Value) {
        let names = ["objects", "parts"];
        for (name, limit) in names.into_iter().zip(self.limits) {
            if limit > 0 {
                shared["storage"]["driver"]["limit"]["multipart"][name] = json!(limit);
            }
        }
    }

    /// Let a phase have parts.
    pub fn split(&self, settings: &mut Value) {
        if let Some(size) = &self.size {
            settings["item"]["data"]["ranges"]["threshold"] = json!(size);
        }
    }
}

const NOTHING: &str = "it sends no PUT or GET that a part size applies to";

/// What a mixed run sends instead. Each of its operations is named only if the
/// run has it, as in v5.
pub(super) fn effect_on_mixed(seeds: bool, creates: bool, reads: bool) -> String {
    let writes = match (seeds, creates) {
        (true, true) => "its seed and CREATE operations send single PUTs",
        (true, false) => "its seed sends single PUTs",
        (false, true) => "its CREATE operations send single PUTs",
        (false, false) if reads => return "its READs send whole GETs".into(),
        (false, false) => return NOTHING.into(),
    };
    let reads = if reads {
        " and its READs whole GETs"
    } else {
        ""
    };
    format!("{writes}{reads}")
}

impl Whole {
    /// Whether and why a run has no parts. `existing` is set if it works on
    /// objects that are there already.
    pub fn of(workload: Workload, existing: bool, mixed: impl FnOnce() -> String) -> Option<Self> {
        let (run, effect) = match workload {
            Workload::Read if existing => ("read --items-file", "each object is read whole"),
            Workload::Mixed => ("mixed", &*mixed()),
            Workload::Delete if existing => ("delete", NOTHING),
            Workload::Delete => ("delete", "its seed sends single PUTs"),
            Workload::Mock => ("mock", NOTHING),
            Workload::List => ("list", NOTHING),
            // Tables does not get here.
            _ => return None,
        };
        Some(Self {
            run: run.into(),
            effect: effect.into(),
        })
    }
}
