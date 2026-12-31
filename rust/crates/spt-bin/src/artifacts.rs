use crate::driver::{Step, listing::Found};
use serde_json::{Value, json};
use spt_engine::Report;
use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    time::SystemTime,
};

pub(crate) const HEADER: &str = "schema_version,engine_run_id,step_id,worker_id,contexts,terminal,selected,accepted,failed,unattempted,unresolved,terminal_results,generator_buffered,driver_queued,in_flight";

pub fn open(home: &Path, id: &str, redacted: &Value) -> Result<PathBuf, String> {
    open_for_engine(home, id, redacted, &crate::build())
}

pub fn open_for_engine(
    home: &Path,
    id: &str,
    redacted: &Value,
    build: &spt_build_info::EngineBuildInfo,
) -> Result<PathBuf, String> {
    let root = home.join("log");
    fs::create_dir_all(&root).map_err(|_| "cannot create log root")?;
    if root.is_symlink() {
        return Err("log root must be a directory".into());
    }
    let dir = root.join(id);
    fs::create_dir(&dir).map_err(|_| "cannot create step directory, use a fresh step id")?;
    let create = || -> io::Result<()> {
        File::create_new(dir.join("errors.log"))?;
        let mut messages = File::create_new(dir.join("messages.log"))?;
        let rdma = redacted["storage"]["driver"]["type"] == "s3-rdma";
        if rdma && !spt_core::uses_rdma(redacted) {
            writeln!(messages, "RDMA disabled by configuration, using HTTP")?;
        }
        serde_yaml_ng::to_writer(File::create_new(dir.join("config.yaml"))?, redacted)
            .map_err(io::Error::other)?;
        serde_json::to_writer_pretty(File::create_new(dir.join("engine.build.json"))?, build)?;
        Ok(())
    };
    create().map_err(|_| "cannot save step configuration")?;
    Ok(dir)
}

// The names that v5 gives in event.loops.json.
pub(crate) fn event_route(bound: bool) -> &'static str {
    if bound { "nic_set" } else { "default" }
}

pub(crate) fn event_source(threads: u64) -> &'static str {
    if threads > 0 {
        "storage.driver.threads"
    } else {
        "default"
    }
}

/// A line for `messages.log` with its level.
pub(crate) type Note = (&'static str, String);

pub(crate) fn note(dir: &Path, id: &str, notes: &[Note]) -> io::Result<()> {
    let lines = notes
        .iter()
        .map(|(level, text)| (*level, format!("{id}: {text}")));
    log(dir, "messages.log", "StorageDriver", lines)
}

/// Add lines from this part of the engine to a log.
pub(crate) fn log(
    dir: &Path,
    name: &str,
    source: &str,
    lines: impl IntoIterator<Item = (&'static str, String)>,
) -> io::Result<()> {
    let ts = spt_core::format_spt_iso8601_utc(SystemTime::now());
    let mut log = File::options().append(true).open(dir.join(name))?;
    for (level, text) in lines {
        writeln!(log, "{ts} | {level} | {source} | main | {text}")?;
    }
    Ok(())
}

pub(crate) fn finish(
    step: &Step,
    v: &Value,
    id: &str,
    shards: usize,
    report: &Report,
    found: Option<Found>,
) -> io::Result<()> {
    let dir = &step.directory;
    let run = &v["run"]["id"];
    let c = report.totals;
    let terminal = c.is_terminally_reconciled() && report.error.is_none();
    let row = format!(
        "{HEADER}\n1,{run},{id},0,1,{terminal},{},{},{},{},{},{},0,0,{}\n",
        c.selected,
        c.accepted,
        c.failed,
        c.unattempted,
        c.unresolved,
        c.accepted + c.failed,
        c.in_custody
    );
    for name in [
        "operation.lifecycle.csv",
        "operation.lifecycle.node-000.csv",
    ] {
        fs::write(dir.join(name), &row)?;
    }
    let threads = &v["storage"]["driver"]["threads"];
    let threads = threads
        .as_u64()
        .or_else(|| threads.as_str()?.parse().ok())
        .unwrap_or_default();
    let route = event_route(step.paths.is_some());
    let source = event_source(threads);
    let contexts = if step.client.is_some() {
        vec![
            json!({"context_index":0,"route":route,"driver_threads":threads,"source":source,"event_loops":shards}),
        ]
    } else {
        Vec::new()
    };
    let events = json!({"schema_version":1,"engine_run_id":run,"step_id":id,"worker_id":"0",
        "hardware_threads":std::thread::available_parallelism().map_or(1,usize::from),
        "event_loops":if contexts.is_empty(){0}else{shards},"contexts":contexts});
    serde_json::to_writer(File::create_new(dir.join("event.loops.json"))?, &events)?;
    if let Some(paths) = &step.paths {
        paths.write(
            dir,
            run.as_i64()
                .ok_or_else(|| io::Error::other("invalid run id"))?,
            id,
            Some((report, step.metrics.totals().2)),
        )?;
    }
    let negotiations = step
        .client
        .iter()
        .chain(step.paths.iter().flat_map(|p| p.clients()))
        .flat_map(|cfg| cfg.tls_evidence())
        .collect::<std::collections::BTreeSet<_>>();
    for evidence in negotiations {
        let ts = spt_core::format_spt_iso8601_utc(SystemTime::now());
        let mode = v["storage"]["net"]["ssl"]["pqcMode"]
            .as_str()
            .unwrap_or("prefer");
        let mut messages = File::options()
            .append(true)
            .open(dir.join("messages.log"))?;
        writeln!(
            messages,
            "{ts} | INFO | StorageDriver | main | {id}: SSL/TLS PQC mode: {mode}"
        )?;
        writeln!(
            messages,
            "{ts} | INFO | StorageDriver | main | {id}: {evidence}"
        )?;
    }
    let mut custody = json!({"selected":c.selected,"attempted":c.attempted(),"accepted":c.accepted,"failed":c.failed,
      "unattempted":c.unattempted,"unresolved":c.unresolved,"in_custody":c.in_custody,
      "terminally_reconciled":terminal,"stop":report.stop.name()});
    if let Some(found) = found {
        found.describe(&mut custody);
    }
    serde_json::to_writer(File::create_new(dir.join("custody.json"))?, &custody)?;
    Ok(())
}
