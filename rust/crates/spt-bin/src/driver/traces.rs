//! What a step writes down about each of its requests, with
//! `output.metrics.trace.persist`, and about the time of each operation, with
//! `output.metrics.timing.persist`. Nothing else looks at any of this.
use serde_json::Value;
use spt_core::{
    OpType,
    trace::{Row, Status, TIMING, TRACE, Trace},
    versions,
};
use spt_driver_fs as fs;
use spt_driver_s3::{RequestError, status_of};
use spt_engine::Sample;
use std::{borrow::Cow, fs::File, io, path::Path, sync::Arc, time::Instant};

pub(crate) const LOST: &str = "cannot write all lines of op.trace.csv or timing.metrics.log";

/// What a step with this `result` says if its files have `lost` lines. Whoever
/// reads what is there has to know it.
pub(crate) fn judge(lost: bool, result: Result<(), String>) -> Result<(), String> {
    match result {
        result if !lost => result,
        Ok(()) => Err(LOST.into()),
        Err(reason) => Err(format!("{reason}; {LOST}")),
    }
}

/// Which files the settings of a load ask for.
#[derive(Clone, Copy, Default)]
pub(crate) struct Wanted {
    operations: bool,
    timing: bool,
}

impl Wanted {
    /// A load that `groups` the objects of a request has no operations of which
    /// each is about one.
    pub fn parse(v: &Value, groups: bool) -> Result<Self, &'static str> {
        let asked = |name: &str| v["output"]["metrics"][name]["persist"] == true;
        let wanted = Self {
            operations: asked("trace"),
            timing: asked("timing") && !groups,
        };
        if wanted.operations && groups {
            return Err(
                "Standalone DELETE cannot use generic single-item operation tracing, and needs output.metrics.trace.persist=false. Its delete.requests.csv has each request",
            );
        }
        Ok(wanted)
    }

    /// The files of a step whose loads want these. They are not open yet.
    pub fn files(loads: impl Iterator<Item = Self> + Clone) -> Traces {
        let file = |wanted: fn(Self) -> bool| loads.clone().any(wanted).then(Arc::default);
        Traces {
            operations: file(|load| load.operations),
            timing: file(|load| load.timing),
        }
    }
}

/// The files of a step, or those that one of its loads writes to.
#[derive(Clone, Default)]
pub(crate) struct Traces {
    pub operations: Option<Arc<Trace>>,
    timing: Option<Arc<Trace>>,
}

impl Traces {
    /// For a load that wants only these.
    pub fn of(&self, wanted: Wanted) -> Self {
        Self {
            operations: self.operations.clone().filter(|_| wanted.operations),
            timing: self.timing.clone().filter(|_| wanted.timing),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.operations.is_none() && self.timing.is_none()
    }

    fn each(&self) -> impl Iterator<Item = (&'static str, &Trace)> {
        let files = [(TRACE, &self.operations), (TIMING, &self.timing)];
        files
            .into_iter()
            .filter_map(|(name, file)| Some((name, &**file.as_ref()?)))
    }

    /// Make the files in the directory of the step.
    pub fn open(&self, step: &Path) -> Result<(), String> {
        self.each().try_for_each(|(name, trace)| {
            let file = File::create_new(step.join(name));
            trace.open(file.map_err(|_| format!("cannot create {name}"))?);
            Ok(())
        })
    }

    /// All lanes have ended. Whether lines of theirs are missing.
    pub fn have_lost(&self) -> bool {
        let whole = [&self.operations, &self.timing].map(|file| {
            let Some(file) = file else {
                return true;
            };
            file.is_whole()
        });
        whole.contains(&false)
    }

    /// An operation is over.
    pub fn time(&self, duration: u64, result: Option<&Sample>) {
        if let (Some(trace), Some(sample)) = (&self.timing, result) {
            // Without an answer, it took all of the time to get one.
            let latency = sample.first_byte_us.map(|_| sample.latency_us);
            trace.time(latency.unwrap_or(duration), duration);
        }
    }

    /// An operation is over that sent no request.
    /// Without a size it has failed.
    pub fn local(&self, op: OpType, path: &str, began: Option<Instant>, size: Option<u64>) {
        if let Some(trace) = &self.operations {
            trace.write(Row {
                status: match size {
                    Some(_) => Status::Succeeded,
                    None => Status::Client,
                },
                start: began,
                duration: size.and(began).map(micros),
                size: Some(size.unwrap_or_default()),
                ..Row::plain(op, path)
            });
        }
    }

    /// Likewise on a file, unless the step has broken it off.
    pub fn file(&self, op: OpType, path: &str, began: Instant, result: &Result<Sample, fs::Error>) {
        let Some(trace) = &self.operations else {
            return;
        };
        let row = Row {
            start: Some(began),
            ..Row::plain(op, path)
        };
        let duration = micros(began);
        trace.write(match result {
            Ok(sample) => Row {
                duration: Some(duration),
                // All of its data has been asked for and has come.
                latency: duration,
                data_latency: sample.first_byte_us.unwrap_or_default(),
                size: Some(sample.bytes),
                ..row
            },
            Err(reason) if reason.is_interrupted() => return,
            Err(reason) => Row {
                status: match reason.kind() {
                    _ if reason.differs() => Status::Corrupt,
                    io::ErrorKind::PermissionDenied => Status::Auth,
                    io::ErrorKind::StorageFull => Status::Space,
                    _ => Status::Io,
                },
                ..row
            },
        });
    }

    /// An object is over whose parts were read one by one, and each of them has a
    /// row of its own. Its version is empty if it is not known or not asked for.
    pub fn whole(
        &self,
        [path, version]: [&str; 2],
        began: Instant,
        duration: u64,
        result: Result<&Sample, RequestError>,
    ) {
        if let Some(trace) = &self.operations {
            let mut named = Cow::Borrowed(path);
            if !version.is_empty() {
                versions::add(named.to_mut(), version);
            }
            trace.write(Row {
                status: result
                    .map_or_else(|reason| status_of(reason, false), |_| Status::Succeeded),
                start: Some(began),
                duration: Some(duration),
                latency: result.map_or(0, |sample| sample.latency_us),
                ..Row::plain(OpType::Read, &named)
            });
        }
    }

    /// An operation on tables is over, which can have sent any number of requests.
    #[cfg(feature = "s3-tables")]
    pub fn table(&self, op: OpType, began: Instant, result: Option<&Sample>) {
        if let Some(trace) = &self.operations {
            trace.write(Row {
                status: result.map_or(Status::Io, |_| Status::Succeeded),
                start: Some(began),
                duration: Some(micros(began)),
                latency: result.map_or(0, |sample| sample.latency_us),
                size: Some(result.map_or(0, |sample| sample.bytes)),
                ..Row::plain(op, "")
            });
        }
    }
}

fn micros(began: Instant) -> u64 {
    began.elapsed().as_micros().max(1) as u64
}
