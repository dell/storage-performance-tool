use crate::{
    artifacts,
    driver::{self, Plan, Step},
    settings,
};
use serde_json::{Value, json};
use spt_api::Publisher;
use spt_config::Config;
use spt_core::OpType;
use spt_data::Items;
use spt_engine::Stop;
use spt_metrics::native::StepMetrics;
use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub struct Scenario {
    pub base: Config,
    pub home: PathBuf,
    pub trusted: bool,
    pub cancel: Arc<AtomicBool>,
    pub publish: Publisher,
}

impl Scenario {
    pub fn script(&self, source: &str) -> Result<(), String> {
        let config = if self.trusted {
            self.base.values().clone()
        } else {
            self.base.redacted()
        };
        spt_js::execute(
            source,
            &config,
            &self.home,
            self.trusted,
            self.cancel.clone(),
            |class, overlay| self.step(&class, &overlay),
        )
    }
    pub fn step(&self, class: &str, overlay: &Value) -> Result<(), String> {
        if self.cancel.load(Relaxed) {
            return Err("run cancelled".into());
        }
        let mut config = self.base.for_step()?;
        let precondition = class == "PreconditionLoad";
        let op = match class {
            "Load" => None,
            "PreconditionLoad" | "CreateLoad" => Some("create"),
            "ReadLoad" => Some("read"),
            "DeleteLoad" => Some("delete"),
            "NoopLoad" => Some("noop"),
            _ => return Err("unsupported native load step".into()),
        };
        if let Some(name) = op {
            config.merge(&json!({"load":{"op":{"type":name}}}))?;
        }
        config.merge(overlay)?;
        if precondition {
            config.merge(&json!({"output":{"metrics":{"average":{"persist":false},"summary":{"persist":false},"trace":{"persist":false}}}}))?;
        }
        if config.values()["load"]["step"]["id"].is_null() {
            let ns = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            config.merge(&json!({"load":{"step":{"id":format!("step-{ns}")}}}))?;
        }
        let v = config.values();
        settings::verify(v, self.trusted)?;
        let id = v["load"]["step"]["id"]
            .as_str()
            .ok_or("invalid load.step.id")?;
        let dir = artifacts::open(&self.home, id, config.redacted())?;
        let result = self.execute_step(v, id, dir.clone(), precondition);
        if result.is_err()
            && let Ok(mut log) = File::options().append(true).open(dir.join("errors.log"))
        {
            let _ = writeln!(
                log,
                "Step failed or was cancelled. Check the terminal operation counts."
            );
        }
        result
    }

    fn execute_step(
        &self,
        v: &Value,
        id: &str,
        directory: PathBuf,
        precondition: bool,
    ) -> Result<(), String> {
        let op = settings::operation(v)?;
        let items = Items::from_config(v, op.as_str())?;
        let limits = settings::limits(v, items.len(), items.size())?;
        if op == OpType::Delete
            && (items.len().is_none() || v["load"]["op"]["recycle"]["mode"] == true)
        {
            return Err("cleanup requires a finite item list without recycling".into());
        }
        if limits.count.is_none() && limits.duration.is_none() {
            return Err("specify a count, a duration or a finite item input".into());
        }
        let shuffle = if v["load"]["op"]["shuffle"] == true {
            if op != OpType::Read {
                return Err("native shuffle requires a read with an item list".into());
            }
            let rows = items.len().ok_or("native shuffle requires an item list")?;
            let batch = v["load"]["batch"]["size"].as_u64().unwrap_or_default();
            Some(crate::shuffle::Shuffle::new(
                rows.min(limits.count.unwrap_or(rows)),
                batch,
            )?)
        } else {
            None
        };
        let output = if let Some(file) = v["item"]["output"]["file"]
            .as_str()
            .filter(|s| !s.is_empty())
        {
            Some(Mutex::new(BufWriter::new(
                File::create_new(file).map_err(|_| "cannot create fresh item output")?,
            )))
        } else {
            None
        };
        let plan = Arc::new(Plan {
            items,
            shuffle,
            op,
            output,
            mock_root: (op == OpType::Create && v["storage"]["driver"]["type"] == "dummy-mock")
                .then(|| {
                    let base = v["item"]["output"]["path"]
                        .as_str()
                        .unwrap_or("")
                        .trim_matches('/');
                    if base.is_empty() {
                        "/".into()
                    } else {
                        format!("/{base}/")
                    }
                }),
            storage_error: OnceLock::new(),
        });
        let client = driver::prepare(v, &plan, &self.cancel)?;
        let metrics = StepMetrics::new(v, id, op, limits.concurrency, limits.shards)
            .map_err(|_| "invalid step metrics configuration")?;
        let step = Arc::new(Step {
            plan,
            client,
            metrics,
            directory,
            publish: self.publish.clone(),
            last_publish: Mutex::new(Instant::now()),
            precondition,
        });
        let report = spt_engine::run(step.clone(), limits, &self.cancel)?;
        step.metrics.finish();
        let flushed = step
            .plan
            .output
            .as_ref()
            .map(|out| out.lock().unwrap().flush())
            .transpose();
        artifacts::finish(&step, v, id, limits.shards, &report)
            .map_err(|_| "cannot write terminal evidence")?;
        flushed.map_err(|_| "cannot flush item handoff")?;
        if !precondition {
            step.metrics
                .write_artifacts(&step.directory)
                .map_err(|_| "cannot write step results")?;
        }
        let (ok, failed, _) = step.metrics.totals();
        let mut final_row = step.metrics.json();
        if let Some(reason) = step.plan.storage_error.get() {
            fs::write(
                step.directory.join("errors.log"),
                format!("{failed} storage operations failed. First error: {reason}\n"),
            )
            .map_err(|_| "cannot write storage failure evidence")?;
        }
        drop(step);
        let totals = report.totals;
        let cancelled = report.stop == Stop::Cancelled || self.cancel.load(Relaxed);
        let reconciled =
            totals.is_terminally_reconciled() && (ok, failed) == (totals.accepted, totals.failed);
        // A reconciled partial result still feeds the successful inventory
        // to subsequent phases. Qualification independently requires zero failures.
        let succeeded = report.error.is_none() && reconciled && ok > 0;
        final_row["state"] = json!(if cancelled {
            "STOPPED"
        } else if succeeded {
            "COMPLETED"
        } else {
            "FAILED"
        });
        (self.publish)(final_row);
        if let Some(msg) = report.error {
            return Err(msg);
        }
        if cancelled {
            return Err("run cancelled".into());
        }
        if !reconciled {
            return Err("step ended with unreconciled operations".into());
        }
        if ok == 0 {
            return Err(format!("step failed ({ok} succeeded, {failed} failed)"));
        }
        Ok(())
    }
}
