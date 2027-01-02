use crate::Shared;
use crate::directory::Directory;
use axum::{
    Json,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use serde_json::json;
use spt_core::WorkerFile;
use std::fs::File;
use std::{
    collections::BTreeMap,
    io::{Read, Seek, SeekFrom},
};

const PAGE: u64 = 1024 * 1024;
const MISSING: StatusCode = StatusCode::NOT_FOUND;
const RANGE_ERROR: StatusCode = StatusCode::RANGE_NOT_SATISFIABLE;

// Only publish registered engine artifacts. Both the logger and the filename
// may be requested. Worker filenames are reconstructed from the registry.
const ARTIFACTS: &[(&str, &str)] = &[
    ("metrics.File", "metrics.csv"),
    ("metrics.FileTotal", "metrics.total.csv"),
    ("metrics.steady.FileTotal", "metrics.steady.total.csv"),
    ("metrics.threshold.File", "metrics.threshold.csv"),
    ("metrics.threshold.FileTotal", "metrics.threshold.total.csv"),
    ("metrics.bucket.FileTotal", "metrics.bucket.total.csv"),
    (
        "metrics.bucket.steady.FileTotal",
        "metrics.bucket.steady.total.csv",
    ),
    ("metrics.ExtResultsFile", "result.xml"),
    ("metrics.threshold.ExtResultsFile", "result-threshold.xml"),
    ("Config", "config.yaml"),
    ("Cli", "cli.args.log"),
    ("Messages", "messages.log"),
    ("Errors", "errors.log"),
    ("Scenario", "scenario.txt"),
    ("OpTraces", "op.trace.csv"),
    ("engine.build.json", "engine.build.json"),
    ("custody.json", "custody.json"),
    (
        "operation.lifecycle.node-000.csv",
        "operation.lifecycle.node-000.csv",
    ),
    ("OperationLifecycle", "operation.lifecycle.csv"),
    ("RangeRead", "range.read.csv"),
    ("NicPaths", "nic.paths.csv"),
    ("NicSet", "nic.set.json"),
    ("EventLoops", "event.loops.json"),
    ("BucketVersioning", "bucket.versioning.log"),
    ("DeleteMetricsTotal", "delete.metrics.total.csv"),
    ("DeleteRequests", "delete.requests.csv"),
    ("DeleteObjects", "delete.objects.csv"),
    ("DeleteVerification", "delete.verification.csv"),
    ("DeleteCompletion", "delete.complete.json"),
    ("DeleteResidual", "items.csv"),
    ("DeleteSelection", "verify-input.csv"),
    ("DeleteSelectionCompletion", "verify-input.complete.json"),
    ("written.csv", "written.csv"),
    ("written.complete.json", "written.complete.json"),
    ("verified.csv", "verified.csv"),
    ("verified.complete.json", "verified.complete.json"),
    ("IntegrityFailures", "integrity.failures.csv"),
    ("IntegrityPerformance", "integrity.performance.csv"),
    ("MultipartLifecycle", "multipart.lifecycle.csv"),
    ("Multipart", "parts.upload.csv"),
    ("TablesMetrics", "tables.metrics.log"),
    ("TimingMetrics", "timing.metrics.log"),
    ("put-remaining.csv", "put-remaining.csv"),
];

pub(crate) async fn names() -> impl IntoResponse {
    Json(ARTIFACTS.iter().copied().collect::<BTreeMap<_, _>>())
}

pub(crate) fn valid_step(step: &str) -> bool {
    !step.is_empty()
        && step.len() <= 255
        && step != "."
        && step != ".."
        && !(cfg!(windows) && step.ends_with('.'))
        && step.bytes().all(|c| {
            c.is_ascii_alphanumeric() || b"_-.,;~=+@".contains(&c) || (c == b':' && !cfg!(windows))
        })
}

fn open(dir: &Directory, file: &str) -> Option<(File, u64, String)> {
    let f = dir.artifact(file)?;
    let meta = f.metadata().ok()?;
    if !meta.is_file() {
        return None;
    }
    let modified = meta.modified().ok()?;
    // httpdate only represents years 1970 through 9999.
    if modified
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs()
        >= 253402300800
    {
        return None;
    }
    Some((f, meta.len(), httpdate::fmt_http_date(modified)))
}

fn content_type(name: &str) -> &'static str {
    match name.rsplit_once('.').map(|(_, ext)| ext) {
        Some("csv") => "text/csv",
        Some("json") => "application/json",
        Some("xml") => "application/xml",
        Some("yaml") => "application/yaml",
        _ => "text/plain",
    }
}

fn page(headers: &HeaderMap, size: u64) -> Result<(u64, u64), StatusCode> {
    let mut ranges = headers.get_all(header::RANGE).iter();
    let Some(range) = ranges.next() else {
        return Ok((0, size.min(PAGE)));
    };
    if ranges.next().is_some() || size == 0 {
        return Err(RANGE_ERROR);
    }
    let (first, last) = range
        .to_str()
        .ok()
        .and_then(|s| s.strip_prefix("bytes="))
        .and_then(|s| s.split_once('-'))
        .ok_or(RANGE_ERROR)?;
    let number = |s: &str| s.parse::<u64>().map_err(|_| RANGE_ERROR);
    let (start, end) = if first.is_empty() {
        (size.saturating_sub(number(last)?), size)
    } else {
        let end = if last.is_empty() {
            size
        } else {
            number(last)?.saturating_add(1).min(size)
        };
        (number(first)?, end)
    };
    if start >= end {
        return Err(RANGE_ERROR);
    }
    Ok((start, (end - start).min(PAGE)))
}

pub(crate) async fn fetch(
    State(node): State<Shared>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Result<Response, StatusCode> {
    tokio::task::spawn_blocking(move || {
        // Use the raw path so encoded separators and dot segments cannot alias a file.
        let (step, name) = uri
            .path()
            .strip_prefix("/logs/")
            .and_then(|path| path.split_once('/'))
            .ok_or(MISSING)?;
        if !valid_step(step) {
            return Err(MISSING);
        }
        let dir = node.logs().and_then(|logs| logs.step(step));
        let dir = dir.map_err(|_| MISSING)?;
        if name == "index.json" {
            let mut workers = std::collections::BTreeSet::new();
            dir.visit(|name| {
                if let Some(file) = WorkerFile::registered(name)
                    && !ARTIFACTS.iter().any(|(_, fixed)| *fixed == file)
                {
                    workers.insert(file);
                }
            })
            .map_err(|_| MISSING)?;
            let items: Vec<_> = ARTIFACTS
                .iter()
                .copied()
                .chain(workers.iter().map(|file| (file.as_str(), file.as_str())))
                .filter_map(|(logger, file)| {
                    let (_, size, modified) = open(&dir, file)?;
                    Some(json!({
                        "logger":logger, "href":format!("/logs/{step}/{logger}"),
                        "content_type":content_type(file), "size":size, "modified":modified
                    }))
                })
                .collect();
            return Ok(Json(json!({"step_id":step,"items":items})).into_response());
        }
        let worker_file = WorkerFile::registered(name);
        let file = ARTIFACTS
            .iter()
            .find(|(logger, file)| name == *logger || name == *file)
            .map(|(_, file)| *file)
            .or(worker_file.as_deref())
            .ok_or(MISSING)?;
        let (mut input, size, modified) = open(&dir, file).ok_or(MISSING)?;
        let mut response = if method == Method::HEAD {
            [(header::CONTENT_LENGTH, size.to_string())].into_response()
        } else {
            let (offset, len) = match page(&headers, size) {
                Ok(range) => range,
                Err(code) => {
                    return Ok((code, [(header::CONTENT_RANGE, format!("bytes */{size}"))])
                        .into_response());
                }
            };
            let mut bytes = vec![0; len as usize];
            input
                .seek(SeekFrom::Start(offset))
                .and_then(|_| input.read_exact(&mut bytes))
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            if headers.contains_key(header::RANGE) || len < size {
                (
                    StatusCode::PARTIAL_CONTENT,
                    [(
                        header::CONTENT_RANGE,
                        format!("bytes {offset}-{}/{size}", offset + len - 1),
                    )],
                    bytes,
                )
                    .into_response()
            } else {
                bytes.into_response()
            }
        };
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, content_type(file).parse().unwrap());
        response
            .headers_mut()
            .insert(header::LAST_MODIFIED, modified.parse().unwrap());
        response
            .headers_mut()
            .insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
        Ok(response)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}
