//! What connects the driver to the engine.
use super::*;
use crate::driver::Step;
use spt_core::WorkerFile;
use spt_driver_s3_tables::{self as driver, Evidence};
use spt_engine::{
    ByteProgress, Connection, Control, Failure, Limits, Report, Sample, Stop, Workload,
};
use std::{io::Read, sync::Arc, time::Instant};

pub(crate) struct Tables(Arc<driver::Tables>);

impl Tables {
    /// None for a step that works on objects.
    pub fn open(v: &Value) -> Result<Option<Arc<Self>>, String> {
        let tables = spt_core::uses_tables(v).then(|| driver::Tables::new(v));
        Ok(tables
            .transpose()?
            .map(|tables| Arc::new(Self(Arc::new(tables)))))
    }

    pub fn ready(&self) -> Result<(), String> {
        self.0.ready()
    }

    pub fn introduction(&self) -> Vec<Note> {
        self.0.introduction()
    }

    pub fn summary(&self) -> Vec<Note> {
        self.0.summary()
    }

    pub fn tls_evidence(&self) -> Vec<String> {
        self.0.tls_evidence()
    }

    pub fn first_error(&self) -> Option<String> {
        self.0.error().map(ToString::to_string)
    }

    /// Write the metrics of the step that only tables have.
    pub fn leave(&self, dir: &Path) -> io::Result<()> {
        write(dir, METRICS, self.0.evidence())
    }
}

struct Work {
    step: Arc<Step>,
    tables: Arc<Tables>,
}

struct Lane(driver::Lane, Arc<Step>);

impl Connection for Lane {
    const WAITS: bool = true;

    async fn admit(&mut self, index: u64) -> Option<u64> {
        self.0.prepare().await;
        Some(index)
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let plan = &self.1.plan;
        let began = (plan.traces.operations.as_ref()).map(|_| Instant::now());
        let done = self.0.perform(index).await.map(|done| Sample {
            bytes: done.bytes,
            latency_us: done.latency_us,
            first_byte_us: Some(done.ttfb_us),
        });
        if let Some(began) = began {
            plan.traces.table(plan.op, began, done.as_ref().ok());
        }
        done.map_err(|_| Failure::Storage)
    }

    fn has_failed(&mut self) -> bool {
        false
    }
}

impl Workload for Work {
    type Client = Lane;

    fn connect(&self, _: usize, _: usize) -> Result<Lane, String> {
        Ok(Lane(self.tables.0.lane(), self.step.clone()))
    }

    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.step.record(shard, duration, result);
        self.step.plan.traces.time(duration, result);
    }

    fn byte_progress(&self) -> Option<ByteProgress> {
        self.step.byte_progress()
    }

    fn gives_up(&self) -> bool {
        self.step.gives_up()
    }

    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.step.tick(in_flight, exhausted)
    }

    fn close_window(&self, stop: Stop, in_flight: u64) {
        if !matches!(stop, Stop::Exhausted | Stop::ByteLimit) {
            self.tables.0.stop();
        }
        self.step.close_window(stop, in_flight);
    }
}

pub(crate) fn run(
    step: &Arc<Step>,
    tables: &Arc<Tables>,
    limits: Limits,
    control: Control,
) -> Result<Report, String> {
    let work = Work {
        step: step.clone(),
        tables: tables.clone(),
    };
    spt_engine::run(Arc::new(work), limits, control)
}

/// What all workers of a step did.
#[derive(Default)]
pub(crate) struct Merged(Option<Evidence>);

impl Merged {
    /// Add the line of the worker at `index`.
    pub fn add(&mut self, dir: &Path, index: usize, file: fs::File) -> io::Result<()> {
        // A line is much shorter.
        let mut text = String::new();
        file.take(4096).read_to_string(&mut text)?;
        let one: Evidence = text.trim_end().parse().map_err(io::Error::other)?;
        write(dir, &WorkerFile::Tables.name(index), one)?;
        self.0 = Some(self.0.map_or(one, |all| all.join(one)));
        Ok(())
    }

    pub fn leave(&self, dir: &Path) -> io::Result<()> {
        self.0.map_or(Ok(()), |all| write(dir, METRICS, all))
    }
}

/// Leave the line of a step beside its other results.
fn write(dir: &Path, name: &str, line: impl std::fmt::Display) -> io::Result<()> {
    fs::write(dir.join(name), format!("{line}\n"))
}
