use crate::{Publisher, Shared, logs, metrics};
use axum::{
    Json,
    extract::{FromRequest, Multipart, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::task::{JoinHandle, spawn_blocking};

/// Owned, per-run inputs. Apply config and args over fresh defaults, then
/// project run_id and the immutable engine version. Never log raw inputs.
pub struct RunRequest {
    pub run_id: i64,
    pub scenario: Option<String>,
    pub args: Vec<String>,
    pub config: Value,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Submission {
    #[serde(alias = "js")]
    scenario: Option<String>,
    args: Vec<String>,
    #[serde(alias = "defaults")]
    config: serde_json::Map<String, Value>,
}

async fn parse(req: Request) -> Result<Submission, StatusCode> {
    const BAD: StatusCode = StatusCode::BAD_REQUEST;
    if req.headers().get_all(header::CONTENT_TYPE).iter().count() > 1 {
        return Err(BAD);
    }
    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|h| h.to_str().map_err(|_| BAD))
        .transpose()?
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if content_type == "multipart/form-data" {
        let mut form = Multipart::from_request(req, &()).await.map_err(|_| BAD)?;
        let mut input = Submission::default();
        let mut has_defaults = false;
        while let Some(field) = form.next_field().await.map_err(|e| e.status())? {
            match field.name() {
                Some("scenario") if input.scenario.is_none() => {
                    let bytes = field.bytes().await.map_err(|e| e.status())?;
                    input.scenario = Some(String::from_utf8(bytes.to_vec()).map_err(|_| BAD)?);
                }
                Some("defaults") if !has_defaults => {
                    has_defaults = true;
                    let is_json =
                        matches!(field.content_type(), Some("application/json" | "text/json"));
                    let bytes = field.bytes().await.map_err(|e| e.status())?;
                    // Config is a tree. Allow JSON but never expand YAML alias graphs.
                    input.config = if is_json || (bytes.contains(&b'&') && bytes.contains(&b'*')) {
                        serde_json::from_slice(&bytes).map_err(|_| BAD)?
                    } else {
                        serde_yaml_ng::from_slice(&bytes).map_err(|_| BAD)?
                    };
                }
                _ => return Err(BAD),
            }
        }
        return Ok(input);
    }
    let bytes = axum::body::to_bytes(req.into_body(), 2 * 1024 * 1024)
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    match content_type.as_str() {
        "" if bytes.is_empty() => Ok(Submission::default()),
        "application/json" | "text/json" => serde_json::from_slice(&bytes).map_err(|_| BAD),
        "application/javascript" | "text/javascript" => Ok(Submission {
            scenario: Some(String::from_utf8(bytes.to_vec()).map_err(|_| BAD)?),
            ..Submission::default()
        }),
        _ => Err(StatusCode::UNSUPPORTED_MEDIA_TYPE),
    }
}

pub(crate) fn timestamp() -> String {
    OffsetDateTime::now_utc().format(&Rfc3339).unwrap()
}

pub(crate) struct Slot {
    pub worker: Option<JoinHandle<()>>,
    active: Option<Arc<AtomicBool>>,
    id: i64,
    last_generated: i64,
    status: Value,
    pub rows: Vec<Value>,
    pub fleet: Vec<Value>,
}

impl Slot {
    pub fn new() -> Self {
        Self {
            worker: None,
            active: None,
            id: 0,
            last_generated: 0,
            status: json!({"state":"IDLE", "since":timestamp()}),
            rows: vec![],
            fleet: vec![],
        }
    }

    pub fn begin(&mut self, node: &Shared, id: i64, step: &str) -> (Arc<AtomicBool>, Publisher) {
        let cancel = Arc::new(AtomicBool::new(false));
        self.active = Some(cancel.clone());
        self.id = id;
        self.rows.clear();
        self.fleet.clear();
        self.status = json!({"state":"RUNNING", "since":timestamp(), "run_id":id});
        if !step.is_empty() {
            self.status["step_id"] = json!(step);
        }
        let owner = Arc::downgrade(node);
        let generation = cancel.clone();
        let publish: Publisher = Arc::new(move |value| {
            let Some(node) = owner.upgrade() else { return };
            let rows = metrics::snapshot(value, &node.identity, id);
            let mut slot = node.run.lock().unwrap();
            // Run IDs can be supplied again. Check this exact invocation.
            if slot
                .active
                .as_ref()
                .is_some_and(|c| Arc::ptr_eq(c, &generation))
            {
                if let Some(step) = rows.last().and_then(|row| row.get("step_id")) {
                    slot.status["step_id"] = step.clone();
                }
                if node.worker.is_none()
                    && let Some(last) = rows.last()
                {
                    let state = |row: &Value| match row["state"].as_str() {
                        Some("FAILED" | "STOPPED" | "COMPLETED") => row["state"].clone(),
                        _ if row["terminal"] == true => json!("COMPLETED"),
                        _ => json!("RUNNING"),
                    };
                    // Each step has its rows together, and several can run.
                    let steps = rows.chunk_by(|one, next| one["step_id"] == next["step_id"]);
                    let states = steps.filter_map(|rows| rows.last().map(state));
                    let running = states.into_iter().any(|state| state == "RUNNING");
                    let state = match running {
                        true => json!("RUNNING"),
                        false => state(last),
                    };
                    if slot.status["state"] != state {
                        slot.status["state"] = state;
                        slot.status["since"] = json!(timestamp());
                    }
                }
                (slot.fleet, slot.rows) = rows.into_iter().partition(|row| row["scope"] == "fleet");
            }
        });
        (cancel, publish)
    }

    pub fn cancel(&self) {
        if let Some(cancel) = &self.active {
            cancel.store(true, Ordering::Release);
        }
    }

    fn finish(&mut self, success: bool) {
        let stopped = self.active.take().unwrap().load(Ordering::Acquire);
        self.status["since"] = json!(timestamp());
        self.status["state"] = if stopped {
            json!("STOPPED")
        } else if success {
            json!("COMPLETED")
        } else {
            self.status["category"] = json!("execution");
            self.status["message"] = json!("scenario failed");
            json!("FAILED")
        };
        if self.fleet.is_empty() {
            for row in &mut self.rows {
                row["terminal"] = json!(true);
                row["test_state"] = json!(2);
                if row.get("state").is_some() {
                    row["state"] = self.status["state"].clone();
                }
            }
            return;
        }
        // A later script error changes the run status, never the state of
        // a completed step. An interrupted live cut has no terminal receipt.
        for row in self.fleet.iter_mut().chain(&mut self.rows) {
            if row["terminal"] == true || row["test_state"] == 2 && row.get("state").is_some() {
                continue;
            }
            row["state"] = self.status["state"].clone();
            row["test_state"] = json!(2);
            row["partial"] = json!(true);
            for (section, field) in [
                ("concurrency", "current"),
                ("operations", "success_rate_last"),
                ("operations", "failed_rate_last"),
                ("bandwidth", "bytes_rate_last"),
            ] {
                if let Some(value) = row[section].get_mut(field) {
                    *value = json!(0);
                }
            }
            if row["scope"] == "fleet" {
                row["contributors_present"] = json!([]);
            }
        }
    }
}

pub(crate) async fn start(
    State(node): State<Shared>,
    req: Request,
) -> Result<Response, StatusCode> {
    let worker = node.worker.clone().ok_or(StatusCode::METHOD_NOT_ALLOWED)?;
    let input = parse(req).await?;
    let config = Value::Object(input.config);
    let mut id = match config.pointer("/run/id") {
        None => 0,
        Some(v) => v.as_i64().ok_or(StatusCode::BAD_REQUEST)?,
    };
    let mut step = config
        .pointer("/load/step/id")
        .and_then(Value::as_str)
        .unwrap_or("");
    for arg in &input.args {
        if let Some(raw) = arg.strip_prefix("--run-id=") {
            id = raw.parse().map_err(|_| StatusCode::BAD_REQUEST)?;
        }
        if let Some(raw) = arg.strip_prefix("--load-step-id=") {
            step = raw;
        }
    }
    if id < 0 || (!step.is_empty() && !logs::valid_step(step)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut slot = node.run.lock().unwrap();
    if *node.shutdown.borrow() {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    if slot.active.is_some() {
        return Err(StatusCode::CONFLICT);
    }
    if id == 0 {
        let now = (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
        id = now.max(slot.last_generated + 1);
        if id == slot.id {
            id += 1;
        }
        slot.last_generated = id;
    }
    let (cancel, publish) = slot.begin(&node, id, step);
    let request = RunRequest {
        run_id: id,
        scenario: input.scenario,
        args: input.args,
        config,
    };
    let shared = node.clone();
    slot.worker = Some(tokio::spawn(async move {
        let result = spawn_blocking(move || {
            if cancel.load(Ordering::Acquire) {
                return false;
            }
            worker(request, cancel, publish).is_ok()
        })
        .await;
        shared.run.lock().unwrap().finish(result.unwrap_or(false));
    }));
    Ok((StatusCode::ACCEPTED, [(header::ETAG, id.to_string())]).into_response())
}

pub(crate) async fn status(State(node): State<Shared>) -> Json<Value> {
    Json(node.run.lock().unwrap().status.clone())
}

pub(crate) async fn head(State(node): State<Shared>) -> Response {
    let slot = node.run.lock().unwrap();
    if slot.active.is_some() {
        (StatusCode::OK, [(header::ETAG, slot.id.to_string())]).into_response()
    } else {
        StatusCode::NO_CONTENT.into_response()
    }
}

pub(crate) async fn check(State(node): State<Shared>, headers: HeaderMap) -> StatusCode {
    match_run(node, headers, false)
}

pub(crate) async fn stop(State(node): State<Shared>, headers: HeaderMap) -> StatusCode {
    match_run(node, headers, true)
}

fn match_run(node: Shared, headers: HeaderMap, stop: bool) -> StatusCode {
    let mut values = headers.get_all(header::IF_MATCH).iter();
    let id = values
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<i64>().ok());
    if id.is_none() || values.next().is_some() {
        return StatusCode::BAD_REQUEST;
    }
    let slot = node.run.lock().unwrap();
    if slot.active.is_none() {
        return StatusCode::NO_CONTENT;
    }
    if id != Some(slot.id) {
        return if stop {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::NO_CONTENT
        };
    }
    if stop {
        slot.cancel();
    }
    StatusCode::OK
}
