use crate::{Shared, redact, run::timestamp};
use axum::{
    Json,
    extract::{Query, State},
    http::{StatusCode, header},
    response::IntoResponse,
};
use serde_json::{Value, json};
use std::{collections::HashMap, fmt::Write};
use time::OffsetDateTime;

/// Accept the native StepMetricsRegistry row or a set of prebuilt Java-style rows.
/// Preserve measured values and attach the node's authoritative run identity.
pub(crate) fn snapshot(value: Value, identity: &Value, id: i64) -> Vec<Value> {
    let rows = match value {
        Value::Array(rows) => rows,
        row => vec![row],
    };
    rows.into_iter()
        .filter_map(|mut row| {
            redact(&mut row);
            let obj = row.as_object_mut()?;
            let fleet = obj.get("scope").is_some_and(|scope| scope == "fleet");
            obj.extend(identity.as_object()?.clone());
            obj.insert("metrics_schema".into(), json!(5));
            if fleet {
                obj.insert("scope".into(), json!("fleet"));
                obj.insert("role".into(), json!("aggregate"));
                if obj.get("partial").is_some_and(|partial| partial == true) {
                    obj.remove("terminal");
                }
            } else {
                obj.insert(
                    "role".into(),
                    json!(if id == 0 { "worker" } else { "entry" }),
                );
            }
            obj.insert(
                "run_id".into(),
                json!(if id == 0 {
                    String::new()
                } else {
                    id.to_string()
                }),
            );
            obj.insert("sample_ts".into(), json!(timestamp()));
            obj.entry("timestamp").or_insert_with(|| {
                json!(OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
            });
            obj.entry("step_id").or_insert(json!(""));
            obj.entry("op_type").or_insert(json!("none"));
            obj.entry("test_state").or_insert(json!(i32::from(id != 0)));
            obj.entry("limit").or_insert(json!({"type":"none"}));
            let unbounded = id != 0 && obj["limit"]["type"] == "none";
            obj.entry("unbounded").or_insert(json!(unbounded));
            obj.entry("overall_unbounded").or_insert(json!(unbounded));
            obj.entry("completion_percent").or_insert(json!(0));
            let completion = obj["completion_percent"].clone();
            obj.entry("overall_completion_percent")
                .or_insert(completion);
            let counter = |name: &str| obj.get(name).and_then(Value::as_u64).unwrap_or_default();
            let (success, failed, bytes, current) = (
                counter("count_succ"),
                counter("count_fail"),
                counter("bytes"),
                counter("concurrency_curr"),
            );
            let elapsed = obj
                .get("elapsed_s")
                .and_then(Value::as_f64)
                .unwrap_or_default();
            obj.entry("elapsed_time_seconds").or_insert(json!(elapsed));
            obj.entry("operations").or_insert_with(|| {
                json!({
                    "success_count":success,"failed_count":failed,"corrupt_count":0,
                    "success_rate_last":0.0,"failed_rate_last":0.0
                })
            });
            obj.entry("bandwidth")
                .or_insert_with(|| json!({"bytes_total":bytes,"bytes_rate_last":0.0}));
            obj.entry("concurrency")
                .or_insert_with(|| json!({"current":current,"mean":0.0}));
            if id == 0 {
                obj.insert(
                    "timing".into(),
                    json!({"latency_mean_us":0.0,"duration_mean_us":0.0,"ttfb":null}),
                );
            }
            Some(row)
        })
        .collect()
}

fn rows(node: &Shared, slot: &crate::run::Slot) -> Vec<Value> {
    if !slot.rows.is_empty() {
        return slot.rows.clone();
    }
    // An idle or absent entry contributes no measurement. Keep the v5
    // non-empty idle sample without copying peer counts or terminal state.
    let mut idle = snapshot(json!({}), &node.identity, 0);
    if !slot.fleet.is_empty() {
        idle[0]["role"] = json!("entry");
    }
    idle
}

fn diagnostics(rows: &mut [Value], slot: &crate::run::Slot, query: &HashMap<String, String>) {
    if query
        .get("verbose")
        .is_some_and(|s| s == "1" || s.eq_ignore_ascii_case("true"))
    {
        let distributed = slot.fleet.iter().filter(|r| r["test_state"] == 1).count();
        let local = slot.rows.iter().filter(|r| r["test_state"] == 1).count();
        for row in rows {
            row["diag_distributed_contexts"] = json!(distributed);
            row["diag_local_contexts"] = json!(local);
        }
    }
}

pub(crate) async fn node(
    State(node): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Vec<Value>> {
    let slot = node.run.lock().unwrap();
    let mut rows = rows(&node, &slot);
    diagnostics(&mut rows, &slot, &query);
    Json(rows)
}

// Java FleetMetricsHandler returns 404 when there are no distributed contexts.
pub(crate) async fn fleet(
    State(node): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let slot = node.run.lock().unwrap();
    if slot.fleet.is_empty() {
        return Err(StatusCode::NOT_FOUND);
    }
    let mut rows = slot.fleet.clone();
    diagnostics(&mut rows, &slot, &query);
    Ok(Json(rows))
}

pub(crate) async fn prometheus(State(node): State<Shared>) -> impl IntoResponse {
    let mut body = String::new();
    let current = rows(&node, &node.run.lock().unwrap());
    for (i, row) in current.iter().enumerate() {
        let label = |key: &str| {
            row[key]
                .as_str()
                .unwrap_or_default()
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n")
        };
        let mut labels = format!(
            "step_id=\"{}\",op_type=\"{}\",run_id=\"{}\"",
            label("step_id"),
            label("op_type"),
            label("run_id")
        );
        // A pipeline can have an operation twice. Equal labels would make one
        // series of two.
        let step = ["step_id", "run_id"];
        let before = current[..i]
            .iter()
            .filter(|other| step.iter().all(|key| other[key] == row[key]));
        if before
            .clone()
            .any(|other| other["op_type"] == row["op_type"])
        {
            write!(labels, ",load=\"{}\"", before.count() + 1).unwrap();
        }
        for (name, path) in [
            ("success_op_count", "/operations/success_count"),
            ("failed_op_count", "/operations/failed_count"),
            ("corrupt_op_count", "/operations/corrupt_count"),
            ("byte_count", "/bandwidth/bytes_total"),
            ("concurrency_last", "/concurrency/current"),
            ("elapsed_time_value", "/elapsed_time_seconds"),
            ("completion_percent_value", "/completion_percent"),
            ("test_state_value", "/test_state"),
        ] {
            if let Some(Value::Number(value)) = row.pointer(path) {
                writeln!(body, "spt_{name}{{{labels}}} {value}").unwrap();
            }
        }
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}
