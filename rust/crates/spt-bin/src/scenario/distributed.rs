//! Prepare once per step. Keep paths, scenario evaluation and output on
//! the controller. Scatter and collection use blocking files off-runtime.
mod custody;
mod receipt;

use super::*;
use custody::Counts;
use receipt::{Expected, Receipt};
use spt_build_info::EngineBuildInfo;
use spt_cluster::{
    LinearPlan,
    fleet::Evidence,
    session::{Artifact, StepInput},
};
use spt_metrics::native::Contribution;
use std::{io, path::Path};

pub struct DistributedStep<'a> {
    plan: LinearPlan<'a>,
    inputs: Vec<StepInput>,
    source: Option<PathBuf>,
    home: PathBuf,
    id: String,
    run: i64,
    op: OpType,
    redacted: Value,
    metrics: MetricsConfig,
    concurrency: usize,
    output: Option<PathBuf>,
    precondition: bool,
}

impl<'a> DistributedStep<'a> {
    pub fn validate(
        config: &'a Config,
        home: &Path,
        precondition: bool,
    ) -> Result<Self, StepError> {
        let plan = LinearPlan::new(config)?;
        let v = config.values();
        let run = v["run"]["id"].as_i64().ok_or("invalid run id")?;
        let id = v["load"]["step"]["id"]
            .as_str()
            .ok_or("missing step id")?
            .to_string();
        spt_config::validate_step_id(&id)?;
        let op = settings::operation(v)?;
        let path = |key: &str| {
            v["item"][key]["file"]
                .as_str()
                .filter(|p| !p.is_empty())
                .map(PathBuf::from)
        };
        let source = path("input");
        let output = path("output");
        let mut inputs = Vec::new();
        let mut concurrency = 0;
        for i in 0..plan.participants().len() {
            let mut slice = plan.slice(i)?;
            let checked =
                ValidatedStep::resolved(&slice, home.to_owned(), true, precondition, None)?;
            concurrency = checked.limits.concurrency;
            slice.merge(
                &json!({"item-input-file":null,"item-output-file":null,"run-scenario":null}),
            )?;
            slice.check_participant()?;
            inputs.push(StepInput {
                config: slice,
                inventory: None,
                output: output.is_some(),
                precondition,
            });
        }
        Ok(Self {
            plan,
            inputs,
            source,
            home: home.to_owned(),
            id,
            run,
            op,
            redacted: config.redacted(),
            metrics: MetricsConfig::parse(v).map_err(|e| e.to_string())?,
            concurrency,
            output,
            precondition,
        })
    }

    pub fn prepare(
        mut self,
        build: &EngineBuildInfo,
        cancel: &AtomicBool,
    ) -> Result<(Vec<StepInput>, Collection), String> {
        if let Some(source) = self.source {
            let file = File::open(source).map_err(|_| "cannot open controller inventory")?;
            let shards = self.plan.scatter(file, cancel)?;
            for (input, shard) in self.inputs.iter_mut().zip(shards) {
                input.inventory = Some(shard);
            }
        }
        if cancel.load(Relaxed) {
            return Err("run cancelled".into());
        }
        let slots = self
            .plan
            .participants()
            .iter()
            .zip(&self.inputs)
            .map(|(name, input)| {
                let idle = input
                    .inventory
                    .as_ref()
                    .is_some_and(|i| i.description().rows == 0);
                (name.clone(), idle)
            })
            .collect();
        let dir = artifacts::open_for_engine(&self.home, &self.id, &self.redacted, build)?;
        let output = self
            .output
            .map(|p| File::create_new(p).map(BufWriter::new))
            .transpose()
            .map_err(|_| "cannot create fresh item output")?;
        let collection = Collection {
            build: build.clone(),
            slots,
            dir,
            run: self.run,
            id: self.id,
            op: self.op,
            metrics: self.metrics,
            concurrency: self.concurrency,
            output,
            precondition: self.precondition,
        };
        Ok((self.inputs, collection))
    }
}

pub struct Collection {
    build: EngineBuildInfo,
    slots: Vec<(String, bool)>,
    dir: PathBuf,
    run: i64,
    id: String,
    op: OpType,
    metrics: MetricsConfig,
    concurrency: usize,
    output: Option<BufWriter<File>>,
    precondition: bool,
}

impl Collection {
    /// Poll the coalesced cuts outside the worker RPC tasks. Results and
    /// terminal publication always come from independently checked files.
    pub async fn observe<S: spt_cluster::fleet::Session>(
        &self,
        fleet: &mut spt_cluster::fleet::Fleet<S>,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
        publish: &Publisher,
    ) -> Result<Vec<Result<Evidence, &'static str>>, &'static str> {
        let nodes: Vec<_> = self.slots.iter().map(|(name, _)| name.clone()).collect();
        let metrics = self
            .metrics
            .clone()
            .start(&self.id, self.op, self.concurrency, 1)
            .with_node_id(&nodes[0]);
        let (run, updates) = fleet.observed(inputs, cancel);
        tokio::pin!(run);
        loop {
            tokio::select! {
                biased;
                result = &mut run => return result,
                _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {
                    let cuts: Vec<_> = updates.iter().map(|rx| rx.borrow().clone()).collect();
                    if let Some(row) = metrics.live_fleet(&nodes, &cuts) {
                        publish(row);
                    }
                }
            }
        }
    }
}

fn persist(path: &Path, data: &Value) -> io::Result<()> {
    let file = File::create_new(path)?;
    serde_json::to_writer(file, data).map_err(io::Error::other)
}

fn copy_files(dir: &Path, i: usize, evidence: &mut Evidence, valid: bool) -> io::Result<()> {
    for (kind, stem, ext) in [
        (Artifact::Errors, "errors", "log"),
        (Artifact::Messages, "messages", "log"),
        (Artifact::Total, "metrics.total", "csv"),
        (Artifact::Steady, "metrics.steady.total", "csv"),
        (Artifact::Periodic, "metrics", "csv"),
        (Artifact::Result, "result", "xml"),
    ] {
        // Even an early setup failure can have a safe worker diagnosis.
        if !valid && kind != Artifact::Errors {
            continue;
        }
        if let Some(mut file) = evidence.files.remove(&kind) {
            let mut out = File::create_new(dir.join(format!("{stem}.node-{i:03}.{ext}")))?;
            io::copy(&mut file, &mut out)?;
        }
    }
    Ok(())
}

impl Collection {
    pub fn finish(
        self,
        slots: Vec<Result<Evidence, &'static str>>,
        started: SystemTime,
        publish: &Publisher,
        cancelled: bool,
    ) -> Result<(), String> {
        self.collect(slots, started, publish, cancelled)
            .map_err(|_| "cannot publish distributed step evidence".to_owned())?
    }

    fn collect(
        self,
        slots: Vec<Result<Evidence, &'static str>>,
        started: SystemTime,
        publish: &Publisher,
        cancelled: bool,
    ) -> io::Result<Result<(), String>> {
        let Self {
            build,
            slots: planned,
            dir,
            run,
            id,
            op,
            metrics,
            concurrency,
            mut output,
            precondition,
        } = self;
        let mut errors = File::options().append(true).open(dir.join("errors.log"))?;
        if planned.len() != slots.len() {
            writeln!(errors, "Unexpected number of worker receipts.")?;
            return Ok(Err("incomplete worker evidence".into()));
        }
        let mut inputs = Vec::with_capacity(slots.len());
        let mut totals = Counts::default();
        let mut complete = true;
        let mut terminal = true;
        let mut stopped = cancelled;
        let mut cause: Option<String> = None;
        let mut lifecycle = format!("{}\n", artifacts::HEADER);
        for (i, ((name, idle), slot)) in planned.into_iter().zip(slots).enumerate() {
            let expected = Expected {
                run,
                id: &id,
                op,
                build: &build,
                idle,
                output: output.is_some(),
            };
            let mut worker = slot.ok();
            let result = if let Some(e) = &mut worker {
                let receipt = Receipt::read(&expected, e);
                copy_files(&dir, i, e, receipt.is_ok())?;
                receipt
            } else {
                Err("worker session lost")
            };
            let receipt = match result {
                Ok(receipt) => receipt,
                Err(reason) => {
                    writeln!(errors, "Worker {i}: {reason}.")?;
                    complete = false;
                    inputs.push((name, Contribution::Missing));
                    continue;
                }
            };
            let row = receipt.lifecycle(run, &id, i);
            lifecycle.push_str(&row);
            fs::write(
                dir.join(format!("operation.lifecycle.node-{i:03}.csv")),
                format!("{}\n{row}", artifacts::HEADER),
            )?;
            if let Some(mut events) = receipt.events {
                events["worker_id"] = json!(i.to_string());
                persist(&dir.join(format!("event.loops.node-{i:03}.json")), &events)?;
            }
            persist(
                &dir.join(format!("custody.node-{i:03}.json")),
                &receipt.custody,
            )?;
            let reason = receipt.custody["stop"].as_str().unwrap();
            if !idle {
                if cause.as_ref().is_some_and(|prior| prior != reason) {
                    cause = Some("Mixed".into());
                } else {
                    cause = Some(reason.into());
                }
            }
            stopped |= receipt.state == "STOPPED";
            terminal &= receipt.custody["terminally_reconciled"] == true;
            if let Err(reason) = totals.include(&receipt.counts) {
                return Ok(Err(reason.into()));
            }
            if let Some(out) = &mut output {
                let Some(mut file) = worker
                    .as_mut()
                    .and_then(|e| e.files.remove(&Artifact::Items))
                else {
                    return Ok(Err("missing worker inventory".into()));
                };
                io::copy(&mut file, out)?;
            }
            inputs.push((name, receipt.measurement));
        }
        if let Some(out) = &mut output {
            out.flush()?;
        }
        let metrics = match metrics.aggregate(&id, op, concurrency, started, inputs) {
            Ok(value) => value,
            Err(reason) => {
                writeln!(errors, "{reason}")?;
                return Ok(Err(reason.into()));
            }
        };
        let ok = complete && terminal && !stopped && (totals.accepted > 0 || cause.is_none());
        let mut row = metrics.json();
        row["state"] = json!(if stopped {
            "STOPPED"
        } else if ok {
            "COMPLETED"
        } else {
            "FAILED"
        });
        if complete {
            let stop = cause.as_deref().unwrap_or("Idle");
            persist(&dir.join("custody.json"), &totals.json(terminal, stop))?;
            fs::write(dir.join("operation.lifecycle.csv"), lifecycle)?;
            if !precondition {
                metrics.write_artifacts(&dir)?;
            }
        }
        publish(row);
        if ok {
            Ok(Ok(()))
        } else {
            let error = if !complete {
                "incomplete worker evidence"
            } else if stopped {
                "run cancelled"
            } else if !terminal {
                "step ended with unreconciled operations"
            } else {
                "no successful operations"
            };
            writeln!(errors, "{error}")?;
            Ok(Err(error.into()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_controller_opens_item_files() {
        let home = tempfile::tempdir().unwrap();
        let file = home.path().join("source.csv");
        let mut base = Config::load().unwrap();
        base.merge(&json!({
            "storage-driver-type":"dummy-mock","load-step-node-addrs":["other"],
            "load-step-id":"read","load-op-type":"read","run-id":7,
            "item-input-file":file,"load-op-recycle-mode":false,
            "run-scenario":"plan.js","item-data-size":"1KiB"
        }))
        .unwrap();
        let plan = DistributedStep::validate(&base, home.path(), false).unwrap();
        assert!(!home.path().join("log").exists());
        fs::write(&file, "object,0,1024,0/0\n").unwrap();
        let (inputs, collection) = plan
            .prepare(&crate::build(), &AtomicBool::new(false))
            .unwrap();
        assert_eq!(collection.slots.len(), 2);
        assert!(!collection.slots[0].1);
        assert!(collection.slots[1].1);
        for input in inputs {
            let bytes = input.config.encode_participant().unwrap();
            assert!(!bytes.windows(10).any(|s| s == b"source.csv"));
            assert!(!bytes.windows(7).any(|s| s == b"plan.js"));
        }
    }
}
