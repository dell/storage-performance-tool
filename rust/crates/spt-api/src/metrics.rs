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
            obj.extend(identity.as_object()?.clone());
            obj.insert("metrics_schema".into(), json!(5));
            obj.insert(
                "role".into(),
                json!(if id == 0 { "worker" } else { "entry" }),
            );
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

fn rows(node: &Shared) -> Vec<Value> {
    let rows = node.run.lock().unwrap().rows.clone();
    if rows.is_empty() {
        snapshot(json!({}), &node.identity, 0)
    } else {
        rows
    }
}

pub(crate) async fn node(
    State(node): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Vec<Value>> {
    let mut rows = rows(&node);
    if query
        .get("verbose")
        .is_some_and(|s| s == "1" || s.eq_ignore_ascii_case("true"))
    {
        let local = rows.iter().filter(|r| r["test_state"] == 1).count();
        for row in &mut rows {
            row["diag_distributed_contexts"] = json!(0);
            row["diag_local_contexts"] = json!(local);
        }
    }
    Json(rows)
}

// Java FleetMetricsHandler returns 404 when there are no distributed contexts.
pub(crate) async fn no_fleet() -> StatusCode {
    StatusCode::NOT_FOUND
}

pub(crate) async fn prometheus(State(node): State<Shared>) -> impl IntoResponse {
    let mut body = String::new();
    for row in rows(&node) {
        let label = |key: &str| {
            row[key]
                .as_str()
                .unwrap_or_default()
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n")
        };
        let labels = format!(
            "step_id=\"{}\",op_type=\"{}\",run_id=\"{}\"",
            label("step_id"),
            label("op_type"),
            label("run_id")
        );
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
