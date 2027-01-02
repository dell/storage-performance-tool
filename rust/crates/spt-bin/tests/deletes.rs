//! What others see of a step that deletes, while it runs and at its end.
use serde_json::{Value, json};
use spt_bin::Scenario;
use spt_config::Config;
use std::{
    collections::BTreeSet,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex, atomic::AtomicBool},
    thread,
    time::Duration,
};

type Objects = Arc<Mutex<BTreeSet<String>>>;

/// Answers as S3 does, and refuses to delete a key that ends with 07. A batch
/// takes a while.
fn answer(mut stream: TcpStream, objects: &Objects) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    loop {
        let (mut line, mut length) = (String::new(), 0);
        if reader.read_line(&mut line)? == 0 {
            return Ok(());
        }
        loop {
            let mut header = String::new();
            reader.read_line(&mut header)?;
            let header = header.trim().to_ascii_lowercase();
            if header.is_empty() {
                break;
            }
            if let Some(value) = header.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body)?;
        let path = line.split(' ').nth(1).unwrap().to_owned();
        let (status, body) = match line.split(' ').next().unwrap() {
            "HEAD" if path.matches('/').count() < 2 => ("200 OK", String::new()),
            "HEAD" if objects.lock().unwrap().contains(&path) => ("200 OK", String::new()),
            "HEAD" => ("404 Not Found", String::new()),
            "POST" => {
                thread::sleep(Duration::from_millis(20));
                let body = String::from_utf8(body).unwrap();
                let bucket = path.split('?').next().unwrap();
                let mut rows = String::new();
                for part in body.split("<Key>").skip(1) {
                    let key = part.split("</Key>").next().unwrap();
                    if key.ends_with("07") {
                        rows += &format!(
                            "<Error><Key>{key}</Key><Code>AccessDenied</Code><Message>no</Message></Error>"
                        );
                    } else {
                        objects.lock().unwrap().remove(&format!("{bucket}/{key}"));
                        rows += &format!("<Deleted><Key>{key}</Key></Deleted>");
                    }
                }
                let body = format!(
                    "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{rows}</DeleteResult>"
                );
                ("200 OK", body)
            }
            other => panic!("unexpected {other}"),
        };
        // In one piece, so that nothing waits for an acknowledgement.
        let length = body.len();
        let text = format!("HTTP/1.1 {status}\r\nContent-Length: {length}\r\n\r\n{body}");
        stream.write_all(text.as_bytes())?;
    }
}

/// Every row about a step that deletes objects `0..n`, of which the last
/// `gone` are not there, and what it returned.
fn rows(n: usize, gone: usize, more: Value) -> (Vec<Value>, Result<(), String>) {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let there = (0..n - gone).map(|i| format!("/fixture/o{i:04}"));
    let objects: Objects = Arc::new(Mutex::new(there.collect()));
    thread::spawn(move || {
        for stream in listener.incoming() {
            let (stream, objects) = (stream.unwrap(), objects.clone());
            thread::spawn(move || answer(stream, &objects));
        }
    });
    let list = home.path().join("list.csv");
    let keys: String = (0..n).map(|i| format!("fixture,o{i:04},5,\n")).collect();
    fs::write(&list, format!("bucket,key,size,version_id\n{keys}")).unwrap();
    let evidence = spt_integrity::validate(fs::File::open(&list).unwrap()).unwrap();
    spt_integrity::Completion::new(
        &list,
        &evidence,
        77,
        spt_integrity::Producer::CliStager,
        "test",
        spt_integrity::Counts::all(n as u64),
    )
    .and_then(|record| record.publish(&list))
    .unwrap();
    let mut base = Config::load().unwrap();
    base.merge(&json!({
        "run-id": 77, "load-step-id": "delete", "item-input-file": list,
        "storage-driver-type": "s3", "storage-net-node-addrs": "127.0.0.1",
        "storage-net-node-port": port, "storage-driver-limit-concurrency": 2,
        "storage-auth-uid": "user", "storage-auth-secret": "secret",
        "storage-integrity-mode": "metadata", "storage-integrity-input-provenance": "cli_stager",
        "storage-integrity-input-expectedProducerId": "test",
        "load-op-delete-standalone": true, "load-op-delete-batchSize": 10,
        "load-op-delete-seedMillis": 1500, "load-op-delete-workflowStartedEpochNanos": 1,
        "output-metrics-average-period": 0,
    }))
    .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = seen.clone();
    let scenario = Scenario {
        base,
        home: home.path().to_owned(),
        trusted: true,
        cancel: Arc::new(AtomicBool::new(false)),
        publish: Arc::new(move |row| sink.lock().unwrap().push(row)),
        allowed: None,
    };
    let result = scenario.step("DeleteLoad", &more);
    drop(scenario);
    (Arc::into_inner(seen).unwrap().into_inner().unwrap(), result)
}

fn sum(block: &Value, names: &[&str]) -> u64 {
    names.iter().map(|name| block[name].as_u64().unwrap()).sum()
}

/// What holds at any moment.
fn check(row: &Value) -> &Value {
    let delete = &row["delete"];
    assert_eq!(row["delete_detail_expected"], true);
    let (requests, objects) = (&delete["requests"], &delete["objects"]);
    let attempted = sum(
        requests,
        &["full_success", "partial", "failed", "unresolved"],
    );
    assert_eq!(requests["attempted"], attempted, "{requests}");
    let attempted = sum(objects, &["accepted", "failed", "unresolved"]);
    assert_eq!(objects["attempted"], attempted, "{objects}");
    let selected = attempted + sum(objects, &["unattempted"]);
    assert_eq!(objects["selected"], selected, "{objects}");
    let batches = &delete["batches"];
    let count = sum(batches, &["full_batch_count", "partial_batch_count"]);
    assert_eq!(requests["attempted"], count, "{batches}");
    for name in ["selected", "attempted", "accepted", "failed"] {
        let buckets = delete["buckets"].as_array().unwrap();
        let all: u64 = buckets.iter().map(|bucket| sum(bucket, &[name])).sum();
        assert_eq!(objects[name], all, "{name} {buckets:?}");
    }
    delete
}

#[test]
fn a_step_shows_its_objects_while_it_runs_and_at_the_end() {
    let more = json!({
        "load-op-delete-preValidation": true, "load-op-delete-postVerification": true,
        "load-op-delete-verificationTimeoutMillis": 200,
        "load-op-failureBudget-maxFailedObjects": 1000,
    });
    let (rows, result) = rows(1000, 0, more);
    result.unwrap();
    assert!(rows.len() > 1, "only {} rows", rows.len());
    let (last, live) = rows.split_last().unwrap();
    for row in live {
        let delete = check(row);
        assert_eq!(delete["failure_policy"]["outcome"], "running");
        assert_eq!(delete["terminal_reconciled"], false);
        assert_eq!(delete["verification"]["pre_validation_complete"], true);
        assert!(delete["phases"]["scheduled_delete_seconds"].is_null());
    }
    let delete = check(last);
    assert_eq!(last["state"], "COMPLETED");
    assert_eq!(delete["objects"]["accepted"], 990);
    assert_eq!(delete["requests"]["partial"], 10);
    assert_eq!(delete["batches"]["mean_objects_per_request"], 10.);
    let policy = &delete["failure_policy"];
    assert_eq!(policy["outcome"], "completed_within_failure_budget");
    assert_eq!(policy["observed_failure_percent"], 1.);
    let verification = &delete["verification"];
    for (name, count) in [
        ("accepted_absent", 990),
        ("failed_present", 10),
        ("residual", 10),
        ("correctness_failures", 0),
    ] {
        assert_eq!(verification[name], count, "{name} {verification}");
    }
    assert_eq!(verification["removal_confirmed"], false);
    assert_eq!(delete["terminal_reconciled"], true);
    let phases = &delete["phases"];
    assert_eq!(phases["seed"], 1.5);
    assert!(phases["discovery"].is_null() && phases["cleanup"].is_null());
    let wall = phases["total_wall_seconds"].as_f64().unwrap();
    // It says since when the command line has been at it.
    assert!(wall > 1e9 && phases["post_verification"].as_f64().unwrap() >= 0.2);
    assert!(phases["scheduled_delete_seconds"].as_f64().unwrap() >= 1.);
    // Each answer has a time, also one that refuses some of its objects.
    assert_eq!(delete["timing"]["duration"]["count"], 100);
    assert_eq!(delete["timing"]["latency"]["count"], 100);
    if let Ok(path) = std::env::var("KEEP_ROWS") {
        fs::write(path, last.to_string()).unwrap();
    }
}

#[test]
fn a_step_that_cannot_begin_still_says_why() {
    let more = json!({
        "load-op-delete-preValidation": true, "load-op-delete-postVerification": true,
        "load-op-delete-verificationTimeoutMillis": 200,
    });
    let (rows, result) = rows(20, 3, more);
    let error = result.unwrap_err();
    assert!(error.contains("pre-validation failed for 3"), "{error}");
    let [row] = &rows[..] else { panic!("{rows:?}") };
    let delete = check(row);
    assert_eq!(row["state"], "FAILED");
    assert_eq!(delete["objects"]["unattempted"], 20);
    assert_eq!(delete["phases"]["scheduled_delete_seconds"], 0.);
    assert_eq!(delete["failure_policy"]["outcome"], "failed");
    let verification = &delete["verification"];
    assert_eq!(verification["pre_validation_failures"], 3);
    assert_eq!(verification["post_verification_skipped"], true);
    assert_eq!(verification["post_verification_complete"], false);
    if let Ok(path) = std::env::var("KEEP_ROWS") {
        fs::write(path + ".skipped", row.to_string()).unwrap();
    }
}

#[test]
fn a_confirmed_removal_needs_both_looks() {
    for before in [true, false] {
        let more = json!({
            "load-op-delete-preValidation": before, "load-op-delete-postVerification": true,
            "load-op-delete-verificationTimeoutMillis": 1000,
        });
        let (rows, result) = rows(7, 0, more);
        result.unwrap();
        let delete = check(rows.last().unwrap());
        assert_eq!(delete["failure_policy"]["outcome"], "completed_cleanly");
        assert_eq!(delete["verification"]["removal_confirmed"], before);
        assert_eq!(delete["verification"]["verified_absent"], 7);
    }
}
