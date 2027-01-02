//! The settings `load.op.delete` of a step that deletes objects on its own.
use super::budget::Policy;
use serde_json::Value;
use spt_core::{OpType, StepKind};
use std::time::Duration;

#[derive(Clone, Debug)]
pub(crate) struct Settings {
    /// The most objects of a request.
    pub batch: u64,
    /// The step has to go on until its time is over.
    pub timed: bool,
    /// Look for every object before the step, or after it.
    pub before: bool,
    pub after: bool,
    /// How long each of these may repeat what had no clear answer.
    pub timeout: Duration,
    pub policy: Policy,
    /// The name of the list of the objects, if this engine has read it there.
    pub list: Option<String>,
    /// What happened before the step, if the command line says so.
    pub seed: Option<Duration>,
    pub discovery: Option<Duration>,
    /// When all that began, in nanoseconds since 1970.
    pub started: Option<u64>,
}

/// Whether these are the settings of a step that deletes objects on its own.
pub(crate) fn are_asked(v: &Value) -> bool {
    v["load"]["op"]["delete"]["standalone"] == true
}

impl Settings {
    /// None for any other step. Apply the rules of v5. What the command line
    /// says about the selected objects is not used, as their list has it all.
    pub fn parse(v: &Value, op: OpType, kind: StepKind) -> Result<Option<Self>, String> {
        let load = &v["load"];
        let delete = &load["op"]["delete"];
        if !are_asked(v) {
            return Ok(None);
        }
        let set = |value: &Value| value == true;
        let positive = |value: &Value| value.as_u64().is_some_and(|n| n > 0);
        let timed = set(&delete["duration"]);
        let limits = crate::settings::limits(v)?;
        let batch = delete["batchSize"]
            .as_u64()
            .filter(|n| (1..=spt_driver_s3::delete::MAX_OBJECTS as u64).contains(n));
        let (before, after) = (
            set(&delete["preValidation"]),
            set(&delete["postVerification"]),
        );
        let output = v["item"]["output"]["file"].as_str();
        let item = v["item"]["type"].as_str().unwrap_or("data");
        let refusal = if op != OpType::Delete || !item.eq_ignore_ascii_case("data") {
            Some("requires load-op-type=delete and item-type=data")
        } else if kind != StepKind::Ordinary {
            Some("is a step of its own and cannot be a load of another one")
        } else if set(&load["op"]["shuffle"]) {
            Some("cannot use load-op-shuffle")
        } else if timed && limits.duration.is_none() {
            Some("duration mode requires a positive load-step-limit-time")
        } else if timed && limits.count.is_some() {
            Some("duration mode cannot use load-op-limit-count")
        } else if !timed && limits.duration.is_some() {
            Some("with a positive load-step-limit-time requires load-op-delete-duration=true")
        } else if set(&load["op"]["recycle"]["mode"]) {
            Some("does not support recycle mode")
        } else if set(&load["op"]["retry"]) {
            Some("does not support load-op-retry")
        } else if output.is_some_and(|path| !path.is_empty()) {
            Some("cannot use ordinary successful-item output")
        } else if crate::settings::byte_limit(v)? > 0 {
            Some("moves no data and cannot use load-step-limit-size")
        } else if !spt_core::in_metadata_mode(v) {
            Some(
                "needs storage-integrity-mode=metadata, as it deletes what an integrity manifest lists",
            )
        } else {
            None
        };
        if let Some(reason) = refusal {
            return Err(format!("Standalone DELETE {reason}"));
        }
        let Some(batch) = batch else {
            return Err(format!(
                "load-op-delete-batchSize must be between 1 and {}",
                spt_driver_s3::delete::MAX_OBJECTS
            ));
        };
        if delete["selectionOrder"]
            .as_str()
            .is_some_and(|order| !order.trim().is_empty() && order != "canonical")
        {
            return Err("load-op-delete-selectionOrder must be canonical".into());
        }
        let timeout = &delete["verificationTimeoutMillis"];
        if (before || after) && !positive(timeout) {
            return Err("load-op-delete-verificationTimeoutMillis must be positive when verification is enabled".into());
        }
        let time = |key: &str| delete[key].as_u64().map(Duration::from_millis);
        Ok(Some(Self {
            batch,
            timed,
            before,
            after,
            timeout: Duration::from_millis(timeout.as_u64().unwrap_or_default()),
            policy: Policy::parse(v)?,
            list: v["item"]["input"]["file"].as_str().map(String::from),
            seed: time("seedMillis"),
            discovery: time("discoveryMillis"),
            started: delete["workflowStartedEpochNanos"].as_u64(),
        }))
    }

    #[cfg(test)]
    pub fn simple() -> Self {
        let config = spt_config::Config::load().unwrap();
        Self {
            batch: 1,
            timed: false,
            before: false,
            after: false,
            timeout: Duration::from_secs(1),
            policy: Policy::parse(config.values()).unwrap(),
            list: None,
            seed: None,
            discovery: None,
            started: None,
        }
    }

    /// Whether each request has one object.
    pub fn mode(&self) -> &'static str {
        if self.batch == 1 { "single" } else { "batch" }
    }
}
