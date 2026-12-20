use crate::driver::Step;
use serde_json::{Value, json};
use spt_engine::Report;
use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    time::SystemTime,
};

const HEADER: &str = "schema_version,engine_run_id,step_id,worker_id,contexts,terminal,selected,accepted,failed,unattempted,unresolved,terminal_results,generator_buffered,driver_queued,in_flight";

pub fn validate_id(id: &str) -> Result<(), String> {
    if id.is_empty()
        || id.len() > 180
        || id.starts_with('.')
        || id.ends_with('.')
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
    {
        return Err("invalid load.step.id".into());
    }
    Ok(())
}

pub fn open(home: &Path, id: &str, redacted: &Value) -> Result<PathBuf, String> {
    let root = home.join("log");
    fs::create_dir_all(&root).map_err(|_| "cannot create log root")?;
    if root.is_symlink() {
        return Err("log root must be a directory".into());
    }
    let dir = root.join(id);
    fs::create_dir(&dir).map_err(|_| "cannot create step directory, use a fresh step id")?;
    let create = || -> io::Result<()> {
        for name in ["errors.log", "messages.log"] {
            File::create_new(dir.join(name))?;
        }
        serde_yaml_ng::to_writer(File::create_new(dir.join("config.yaml"))?, redacted)
            .map_err(io::Error::other)?;
        serde_json::to_writer_pretty(
            File::create_new(dir.join("engine.build.json"))?,
            &crate::build(),
        )?;
        Ok(())
    };
    create().map_err(|_| "cannot save step configuration")?;
    Ok(dir)
}

pub fn finish(step: &Step, v: &Value, id: &str, shards: usize, report: &Report) -> io::Result<()> {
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
    let contexts = if step.client.is_some() {
        vec![
            json!({"context_index":0,"route":"s3","driver_threads":threads,"source":if threads==0 {"auto"} else {"configured"},"event_loops":shards}),
        ]
    } else {
        Vec::new()
    };
    let events = json!({"schema_version":1,"engine_run_id":run,"step_id":id,"worker_id":"0",
        "hardware_threads":std::thread::available_parallelism().map_or(1,usize::from),
        "event_loops":if contexts.is_empty(){0}else{shards},"contexts":contexts});
    serde_json::to_writer(File::create_new(dir.join("event.loops.json"))?, &events)?;
    for evidence in step.client.iter().flat_map(|cfg| cfg.tls_evidence()) {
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
    let custody = json!({"selected":c.selected,"attempted":c.attempted(),"accepted":c.accepted,"failed":c.failed,
      "unattempted":c.unattempted,"unresolved":c.unresolved,"in_custody":c.in_custody,
      "terminally_reconciled":terminal,"stop":format!("{:?}",report.stop)});
    serde_json::to_writer(File::create_new(dir.join("custody.json"))?, &custody)?;
    Ok(())
}
