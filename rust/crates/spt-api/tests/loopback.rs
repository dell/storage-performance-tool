use axum::{
    body::{Body, to_bytes},
    http::{HeaderMap, Request},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use spt_api::{ApiConfig, Publisher, RunRequest, Server};
use spt_build_info::EngineBuildInfo;
use std::{
    future::pending,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::{
    net::TcpStream,
    task::JoinHandle,
    time::{sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(5);
const AUTH: &str = "Bearer test-session";
const JSON: (&str, &str) = ("Content-Type", "application/json");

fn config(root: &TempDir) -> ApiConfig {
    let mut config = ApiConfig::new(
        EngineBuildInfo::current(vec!["mock".to_owned()]),
        json!({"storage":{"auth":{"secret":"string"}}}),
        json!({"storage":{"auth":{"uid":"hidden","token":"hidden","secret":"hidden"},
            "net":{"http":{"headers":{"AUTHORIZATION":"hidden","cookie":"hidden","X-API-Key":"hidden","set-cookie":"hidden"}}}},
            "run":{"cluster":{"id":"sample"},"sCeNaRiO":"hidden"},
            "nested":[{"x-AMZ-Credential":"hidden","X-Amz-Signature":"hidden","Password":"hidden"}]}),
        root.path(),
    );
    assert_eq!(config.bind.to_string(), "127.0.0.1:9999");
    config.bind.set_port(0);
    config
}

struct Client(SocketAddr);
struct Reply(u16, HeaderMap, String);
impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.2).unwrap()
    }
}

impl Client {
    async fn call(&self, method: &str, path: &str, headers: &[(&str, &str)], data: &str) -> Reply {
        timeout(WAIT, async {
            let socket = TcpStream::connect(self.0).await.unwrap();
            let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
            let client = tokio::spawn(connection);
            let mut request = Request::builder()
                .uri(path)
                .method(method)
                .header("connection", "close");
            if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("host")) {
                request = request.header("host", self.0.to_string());
            }
            for &(key, value) in headers {
                request = request.header(key, value);
            }
            let response = sender
                .send_request(request.body(Body::from(data.to_owned())).unwrap())
                .await
                .unwrap();
            let (parts, body) = response.into_parts();
            let data = to_bytes(Body::new(body), 2 * 1024 * 1024).await.unwrap();
            client.await.unwrap().unwrap();
            Reply(
                parts.status.as_u16(),
                parts.headers,
                String::from_utf8(data.to_vec()).unwrap(),
            )
        })
        .await
        .unwrap()
    }

    async fn get(&self, path: &str) -> Reply {
        self.call("GET", path, &[], "").await
    }

    async fn state(&self, expected: &str) -> Value {
        timeout(WAIT, async {
            loop {
                let reply = self.get("/status").await.json();
                if reply["state"] == expected {
                    return reply;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }

    async fn close(self, server: JoinHandle<std::io::Result<()>>) {
        let reply = self.call("POST", "/shutdown", &[], "").await;
        assert_eq!(reply.0, 202);
        assert_eq!(reply.json(), json!({"accepted":true}));
        timeout(WAIT, server).await.unwrap().unwrap().unwrap();
    }
}

async fn start(
    config: ApiConfig,
    worker: impl Fn(RunRequest, Arc<AtomicBool>, Publisher) -> Result<(), String>
    + Send
    + Sync
    + 'static,
) -> (Client, JoinHandle<std::io::Result<()>>) {
    let server = Server::bind(config, worker).await.unwrap();
    let addr = server.local_addr().unwrap();
    assert!(addr.ip().is_loopback());
    (Client(addr), tokio::spawn(server.serve(pending())))
}

fn wait_until(flag: &AtomicBool) {
    let deadline = Instant::now() + WAIT;
    while !flag.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[tokio::test]
async fn authentication_fails_before_bind_and_covers_every_route() {
    let root = tempfile::tempdir().unwrap();
    for bind in ["0.0.0.0:0", "[::]:0", "192.0.2.1:0"] {
        for token in [
            None,
            Some(""),
            Some(" "),
            Some("bad token"),
            Some("==="),
            Some("bad\r\n"),
        ] {
            let mut cfg = config(&root);
            cfg.bind = bind.parse().unwrap();
            cfg.bearer_token = token.map(String::from);
            let err = Server::bind(cfg, |_, _, _| Ok(())).await.err().unwrap();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        }
    }
    let mut cfg = config(&root);
    cfg.bearer_token = Some("test-session".into());
    let seen = Arc::new(AtomicUsize::new(0));
    let calls = seen.clone();
    let (c, server) = start(cfg, move |_, _, _| {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    })
    .await;
    for (method, path) in [
        ("GET", "/version"),
        ("GET", "/logs"),
        ("GET", "/config"),
        ("GET", "/status"),
        ("GET", "/metrics/json"),
        ("POST", "/run"),
        ("DELETE", "/run"),
        ("POST", "/shutdown"),
    ] {
        for headers in [
            vec![],
            vec![("authorization", "Bearer invalid")],
            vec![("authorization", "Basic test-session")],
            vec![("authorization", AUTH), ("authorization", AUTH)],
        ] {
            let res = c.call(method, path, &headers, "").await;
            assert_eq!(res.0, 401);
            assert_eq!(res.1["www-authenticate"], "Bearer");
            assert!(res.2.is_empty());
        }
    }
    assert_eq!(seen.load(Ordering::Relaxed), 0);
    let auth = [("authorization", AUTH)];
    assert_eq!(c.call("POST", "/run", &auth, "").await.0, 202);
    assert_eq!(c.call("GET", "/version", &auth, "").await.0, 200);
    assert_eq!(c.call("POST", "/shutdown", &auth, "").await.0, 202);
    timeout(WAIT, server).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn startup_contract_and_bad_submissions_are_private() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(&root);
    let version = cfg.version.clone();
    let (c, server) = start(cfg, |_, _, _| Err("hidden".into())).await;
    assert_eq!(c.get("/status").await.json()["state"], "IDLE");
    assert_eq!(
        c.get("/health").await.json(),
        json!({"status":"ok","role":"worker","node_id":c.0.to_string(),"scope":"node","cluster_id":"sample"})
    );
    assert_eq!(c.get("/ready").await.json()["ready"], true);
    assert_eq!(c.get("/version").await.json(), json!(version));
    let accept = [("accept", "application/json")];
    let config = c.call("GET", "/config", &accept, "").await;
    assert!(!config.2.contains("hidden"));
    assert_eq!(config.json()["storage"]["auth"]["secret"], "***");
    assert_eq!(config.json()["run"]["sCeNaRiO"], "***");
    assert_eq!(config.json()["nested"][0]["X-Amz-Signature"], "***");
    assert_eq!(config.json()["run"]["cluster"]["id"], "sample");
    let yaml: Value = serde_yaml_ng::from_str(&c.get("/config").await.2).unwrap();
    assert_eq!(config.json(), yaml);
    assert_eq!(
        c.call("GET", "/config/schema", &accept, "").await.json()["storage"]["auth"]["secret"],
        "string"
    );
    assert_eq!(c.get("/metrics/json").await.json()[0]["test_state"], 0);
    for path in ["/metrics/fleet/json", "/metrics/cluster/json"] {
        assert_eq!(c.get(path).await.0, 404);
        assert_eq!(c.call("POST", path, &[], "").await.0, 405);
    }
    for (header, data, status) in [
        (JSON, "{\"hidden\":1}", 400),
        (JSON, "{\"config\":{\"run\":{\"id\":\"hidden\"}}}", 400),
        (JSON, "{\"args\":[\"--load-step-id=..\"]}", 400),
        (JSON, "{\"scenario\":\"hidden", 400),
        (("Content-Type", "multipart/form-data"), "hidden", 400),
        (("Content-Type", "text/plain"), "hidden", 415),
        (("Origin", "https://example.com"), "", 403),
        (("Host", "example.com"), "", 403),
    ] {
        let reply = c.call("POST", "/run", &[header], data).await;
        assert_eq!(reply.0, status);
        assert!(!reply.2.contains("hidden"));
    }
    assert_eq!(
        c.call("POST", "/run", &[JSON], &"a".repeat(2 * 1024 * 1024 + 1))
            .await
            .0,
        413
    );
    assert_eq!(c.get("/status").await.json()["state"], "IDLE");
    assert_eq!(
        c.call(
            "POST",
            "/run",
            &[("Content-Type", "application/javascript")],
            "hidden"
        )
        .await
        .0,
        202
    );
    let status = c.state("FAILED").await;
    assert_eq!(status["category"], "execution");
    assert!(!status.to_string().contains("hidden"));
    c.close(server).await;
}

#[tokio::test]
async fn multipart_run_stop_cleanup_and_restart() {
    let root = tempfile::tempdir().unwrap();
    let cleanup = Arc::new(AtomicBool::new(false));
    let release = cleanup.clone();
    let old = Arc::new(Mutex::new(None::<Publisher>));
    let saved = old.clone();
    let (c,server) = start(config(&root),move |req,cancel,publish| {
        assert_eq!(req.run_id,42);
        if req.args.is_empty() {
            assert_eq!(req.scenario.as_deref(), Some("Load().run()"));
            assert_eq!(req.config["load"]["step"]["id"],"first");
            *saved.lock().unwrap() = Some(publish.clone());
            publish(json!({"step_id":"first","op_type":"CREATE","count_succ":7,"bytes":77,"secret":"hidden"}));
            wait_until(&cancel);
            wait_until(&release);
            return Err("hidden".into());
        }
        assert_eq!(req.scenario.as_deref(),Some("ReadLoad().run()"));
        assert_eq!(req.config,json!({}));
        assert_eq!(req.args,["--run-id=42"]);
        publish(json!([{"step_id":"next","op_type":"CREATE","operations":{"success_count":11}},
            {"step_id":"next","op_type":"READ","count_succ":9},{"step_id":"next","op_type":"READ","count_succ":8}]));
        saved.lock().unwrap().take().unwrap()(json!({"step_id":"stale"}));
        Ok(())
    }).await;
    assert_eq!(c.call("HEAD", "/run", &[], "").await.0, 204);
    let form = concat!(
        "--test\r\nContent-Disposition: form-data; name=\"scenario\"; filename=\"scenario.js\"\r\n\r\nLoad().run()\r\n",
        "--test\r\nContent-Disposition: form-data; name=\"defaults\"; filename=\"defaults.yaml\"\r\nContent-Type: application/octet-stream\r\n\r\n",
        "run:\n  id: 42\nload:\n  step:\n    id: first\r\n--test--\r\n"
    );
    let post = || {
        c.call(
            "POST",
            "/run",
            &[("Content-Type", "multipart/form-data; boundary=test")],
            form,
        )
    };
    let (a, b) = tokio::join!(post(), post());
    let (ok, busy) = if a.0 == 202 { (a, b) } else { (b, a) };
    assert_eq!((ok.0, busy.0), (202, 409));
    assert_eq!(ok.1["etag"], "42");
    assert_eq!(c.call("HEAD", "/run", &[], "").await.1["etag"], "42");
    let matched = [("if-match", "42")];
    let other = [("if-match", "41")];
    assert_eq!(c.call("GET", "/run", &matched, "").await.0, 200);
    assert_eq!(c.call("GET", "/run", &other, "").await.0, 204);
    assert_eq!(c.get("/run").await.0, 400);
    assert_eq!(c.call("DELETE", "/run", &other, "").await.0, 404);
    assert_eq!(
        c.call("DELETE", "/run", &[("if-match", "hidden")], "")
            .await
            .0,
        400
    );
    assert_eq!(
        c.call("DELETE", "/run", &[matched[0], matched[0]], "")
            .await
            .0,
        400
    );
    timeout(WAIT, async {
        while old.lock().unwrap().is_none() {
            sleep(Duration::from_millis(5)).await;
        }
        loop {
            let reply = c.get("/metrics/json?verbose=1").await;
            assert!(!reply.2.contains("hidden"));
            let row = &reply.json()[0];
            if row["run_id"] == "42" {
                assert_eq!(row["metrics_schema"], 5);
                assert_eq!(row["role"], "entry");
                assert_eq!(row["operations"]["success_count"], 7);
                assert_eq!(row["diag_local_contexts"], 1);
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        c.get("/metrics")
            .await
            .2
            .contains("spt_byte_count{step_id=\"first\",op_type=\"CREATE\",run_id=\"42\"} 77")
    );
    assert_eq!(c.call("DELETE", "/run", &matched, "").await.0, 200);
    assert_eq!(c.get("/status").await.json()["state"], "RUNNING");
    assert_eq!(post().await.0, 409);
    cleanup.store(true, Ordering::Release);
    assert_eq!(c.state("STOPPED").await["run_id"], 42);
    assert_eq!(c.call("DELETE", "/run", &matched, "").await.0, 204);
    let body = r#"{"args":["--run-id=42"],"js":"ReadLoad().run()"}"#;
    assert_eq!(c.call("POST", "/run", &[JSON], body).await.0, 202);
    assert_eq!(c.state("COMPLETED").await["step_id"], "next");
    let data = c.get("/metrics/json").await.json();
    assert_eq!(data[0]["operations"]["success_count"], 11);
    assert_eq!(data[0]["terminal"], true);
    let text = c.get("/metrics").await.2;
    let count = |op: &str, more: &str| {
        let labels = format!("step_id=\"next\",op_type=\"{op}\",run_id=\"42\"{more}");
        let name = format!("spt_success_op_count{{{labels}}} ");
        let lines = text.lines().filter_map(|line| line.strip_prefix(&name));
        lines.collect::<Vec<_>>().join(",")
    };
    assert_eq!(count("CREATE", ""), "11");
    assert_eq!(
        (count("READ", ""), count("READ", ",load=\"3\"")),
        ("9".into(), "8".into())
    );
    c.close(server).await;
}

#[tokio::test]
async fn logs_are_registered_bounded_and_confined() {
    use std::fs;
    let root = tempfile::tempdir().unwrap();
    let step = root.path().join("step-1");
    fs::create_dir(&step).unwrap();
    fs::write(step.join("metrics.total.csv"), "0123456789").unwrap();
    fs::write(step.join("items.csv"), "abc").unwrap();
    fs::write(step.join("metrics.csv"), "x".repeat(1024 * 1024 + 3)).unwrap();
    let evidence = [
        "engine.build.json",
        "custody.json",
        "operation.lifecycle.node-000.csv",
        "nic.paths.node-003.csv",
        "operation.lifecycle.node-001.csv",
        "custody.node-002.json",
        "metrics.steady.total.node-017.csv",
        "errors.node-1024.log",
    ];
    for name in evidence {
        fs::write(step.join(name), "evidence").unwrap();
    }
    for name in [
        "private.txt",
        "custody.node-002.csv",
        "private.node-001.json",
        "nic.paths.node-03.csv",
        "custody.node-02.json",
        "custody.node-0002.json",
        "custody.node-+02.json",
    ] {
        fs::write(step.join(name), "hidden").unwrap();
    }
    fs::hard_link(step.join("private.txt"), step.join("custody.node-003.json")).unwrap();
    fs::write(root.path().join("config.yaml"), "hidden").unwrap();
    let outside = tempfile::tempdir().unwrap();
    fs::write(outside.path().join("config.yaml"), "hidden").unwrap();
    fs::hard_link(
        outside.path().join("config.yaml"),
        step.join("messages.log"),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(outside.path(), root.path().join("elsewhere")).unwrap();
        symlink(
            outside.path().join("config.yaml"),
            step.join("custody.node-004.json"),
        )
        .unwrap();
        symlink(outside.path().join("config.yaml"), step.join("config.yaml")).unwrap();
    }
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{CWD, Mode, mkfifoat};
        mkfifoat(CWD, step.join("errors.log"), Mode::RUSR).unwrap();
    }
    let (c, server) = start(config(&root), |_, _, _| Ok(())).await;
    assert_eq!(
        c.get("/logs/").await.json()["metrics.FileTotal"],
        "metrics.total.csv"
    );
    let index = c.get("/logs/step-1/index.json").await.json();
    assert_eq!(index["step_id"], "step-1");
    assert_eq!(index["items"].as_array().unwrap().len(), 3 + evidence.len());
    for name in evidence {
        assert!(
            index["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|i| i["logger"] == name)
        );
        assert_eq!(c.get(&format!("/logs/step-1/{name}")).await.2, "evidence");
    }
    let log = "/logs/step-1/metrics.FileTotal";
    let entry = index["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["href"] == log)
        .unwrap();
    assert_eq!(entry["size"], 10);
    assert_eq!(entry["content_type"], "text/csv");
    assert_eq!(c.get(log).await.2, "0123456789");
    assert_eq!(c.get("/logs/step-1/items.csv").await.2, "abc");
    let head = c.call("HEAD", log, &[], "").await;
    assert_eq!(head.1["content-length"], "10");
    assert_eq!(head.1["last-modified"].to_str().unwrap(), entry["modified"]);
    assert!(head.2.is_empty());
    for (range, expected) in [
        ("bytes=1-3", "123"),
        ("bytes=7-", "789"),
        ("bytes=-4", "6789"),
        ("bytes=8-100", "89"),
    ] {
        let reply = c.call("GET", log, &[("Range", range)], "").await;
        assert_eq!(reply.0, 206);
        assert_eq!(reply.2, expected);
    }
    for range in ["bytes=9-1", "bytes=1-3,7-9", "bytes=11-", "bytes=-0", "bad"] {
        let reply = c.call("GET", log, &[("Range", range)], "").await;
        assert_eq!(reply.0, 416);
        assert_eq!(reply.1["content-range"], "bytes */10");
    }
    let page = c.get("/logs/step-1/metrics.File").await;
    assert_eq!(page.0, 206);
    assert_eq!(page.2.len(), 1024 * 1024);
    assert_eq!(page.1["content-range"], "bytes 0-1048575/1048579");
    for path in [
        "/logs/step-1/private.txt",
        "/logs/step-1/private.node-001.json",
        "/logs/step-1/nic.paths.node-03.csv",
        "/logs/step-1/custody.node-003.json",
        "/logs/step-1/custody.node-004.json",
        "/logs/step-1/custody.node-002.csv",
        "/logs/step-1/custody.node-0002.json",
        "/logs/step-1/custody.node-02.json",
        "/logs/step-1/custody.node-+02.json",
        "/logs/../Config",
        "/logs/./Config",
        "/logs/%2e%2e/Config",
        "/logs/elsewhere/Config",
        "/logs/step-1/Config",
        "/logs/step-1/Messages",
        "/logs/step-1/Errors",
        "/logs/a%2fb/Config",
        "/logs/step-1/../config.yaml",
        "/logs/step-1/unknown",
        "/logs/missing/index.json",
    ] {
        let reply = c.get(path).await;
        assert_eq!(reply.0, 404, "{path}");
        assert!(!reply.2.contains("hidden"));
    }
    assert_eq!(c.call("DELETE", log, &[], "").await.0, 405);
    assert_eq!(c.get(log).await.2, "0123456789");
    c.close(server).await;
}

#[tokio::test]
async fn shutdown_joins_active_work_and_releases_the_listener() {
    for external in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (began, mut running) = tokio::sync::mpsc::channel(1);
        let (done, mut cleaned) = tokio::sync::mpsc::channel(1);
        let (signal, shutdown) = tokio::sync::oneshot::channel();
        let server = Server::bind(config(&root), move |_, cancel, _| {
            began.blocking_send(()).unwrap();
            wait_until(&cancel);
            std::thread::sleep(Duration::from_millis(20));
            done.blocking_send(()).unwrap();
            Ok(())
        })
        .await
        .unwrap();
        let addr = server.local_addr().unwrap();
        let c = Client(addr);
        let task = tokio::spawn(server.serve(async {
            let _ = shutdown.await;
        }));
        let _stalled_client = TcpStream::connect(addr).await.unwrap();
        let reply = c.call("POST", "/run", &[], "").await;
        assert_eq!(reply.0, 202);
        assert!(reply.1["etag"].to_str().unwrap().parse::<i64>().unwrap() > 0);
        timeout(WAIT, running.recv()).await.unwrap().unwrap();
        if external {
            signal.send(()).unwrap();
            timeout(WAIT, task).await.unwrap().unwrap().unwrap();
        } else {
            c.close(task).await;
        }
        cleaned.try_recv().unwrap();
        let mut cfg = config(&root);
        cfg.bind = addr;
        let (restarted, task) = start(cfg, |_, _, _| Ok(())).await;
        assert_eq!(restarted.get("/status").await.json()["state"], "IDLE");
        restarted.close(task).await;
    }
}

#[tokio::test]
async fn metrics_only_has_no_run_or_shutdown_control() {
    let root = tempfile::tempdir().unwrap();
    let log = root.path().join("log");
    let mut cfg = config(&root);
    cfg.log_root = log.clone();
    let (server, publish) = Server::bind_metrics(cfg, 19).await.unwrap();
    let c = Client(server.local_addr().unwrap());
    let (send, shutdown) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(server.serve(async { shutdown.await.unwrap() }));
    for (method, path) in [("POST", "/run"), ("DELETE", "/run"), ("POST", "/shutdown")] {
        assert_eq!(c.call(method, path, &[], "").await.0, 404);
    }
    for n in 0..1000 {
        publish(json!({"step_id":"external","count_succ":n}));
    }
    let data = c.get("/metrics/json").await.json();
    assert_eq!(data.as_array().unwrap().len(), 1);
    assert_eq!(data[0]["run_id"], "19");
    assert_eq!(data[0]["operations"]["success_count"], 999);
    assert_eq!(c.get("/status").await.json()["step_id"], "external");
    // Another step can follow, and only this process knows that.
    publish(json!({"step_id":"external","test_state":2,"terminal":true}));
    assert_eq!(c.get("/status").await.json()["state"], "RUNNING");
    // The run makes the directory of its steps, if it gets that far.
    assert_eq!(c.get("/logs/external/config.yaml").await.0, 404);
    assert!(!log.exists());
    std::fs::create_dir_all(log.join("external")).unwrap();
    std::fs::write(log.join("external/config.yaml"), "a: 1").unwrap();
    assert_eq!(c.get("/logs/external/config.yaml").await.0, 200);
    send.send(()).unwrap();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    publish(json!({"step_id":"late"}));
}

#[tokio::test]
async fn aborting_the_listener_still_cancels_the_blocking_worker() {
    let root = tempfile::tempdir().unwrap();
    let (events, mut rx) = tokio::sync::mpsc::channel(2);
    let (c, server) = start(config(&root), move |_, cancel, _| {
        events.blocking_send("started").unwrap();
        wait_until(&cancel);
        events.blocking_send("stopped").unwrap();
        Ok(())
    })
    .await;
    assert_eq!(c.call("POST", "/run", &[], "").await.0, 202);
    assert_eq!(timeout(WAIT, rx.recv()).await.unwrap(), Some("started"));
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    assert_eq!(timeout(WAIT, rx.recv()).await.unwrap(), Some("stopped"));
}

#[tokio::test]
async fn native_samples_keep_counts_and_terminal_state() {
    let root = tempfile::tempdir().unwrap();
    let (server, publish) = Server::bind_metrics(config(&root), 19).await.unwrap();
    let c = Client(server.local_addr().unwrap());
    let (send, shutdown) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(server.serve(async { shutdown.await.unwrap() }));
    let m = spt_metrics::native::StepMetrics::new(&json!({}), "read", spt_core::OpType::Read, 1, 1)
        .unwrap();
    m.record(0, true, 512, 20, 5);
    publish(m.json());
    let sample = c.get("/metrics/json").await.json();
    assert_eq!(sample[0]["test_state"], 1);
    assert_eq!(sample[0]["metrics_schema"], 5);
    assert_eq!(sample[0]["operations"]["success_count"], 1);
    publish(json!({"step_id":"incomplete"}));
    assert_eq!(c.get("/metrics/json").await.json()[0]["test_state"], 1);
    m.record(0, false, 123, 20, 5);
    m.finish();
    publish(m.json());
    let sample = c.get("/metrics/json").await.json();
    assert_eq!(sample[0]["test_state"], 2);
    assert_eq!(sample[0]["terminal"], true);
    assert_eq!(sample[0]["operations"]["failed_count"], 1);
    assert_eq!(sample[0]["bandwidth"]["bytes_total"], 512);
    send.send(()).unwrap();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn fleet_aliases_keep_coverage_separate_from_the_entry_and_reset_between_runs() {
    let root = tempfile::tempdir().unwrap();
    let runs = AtomicUsize::new(0);
    let (c, server) = start(config(&root), move |_, _, publish| {
        let n = runs.fetch_add(1, Ordering::Relaxed);
        let mut entry = json!({"step_id":"read","count_succ":3});
        if n == 0 {
            entry["terminal"] = json!(true);
        }
        if n == 2 {
            publish(entry);
        } else {
            publish(
                json!([entry, {"step_id":"read","scope":"fleet","count_succ":8,
                "role":"entry","partial":n==1,"terminal":true,"test_state":2}]),
            );
        }
        if n == 1 { Err("lost".into()) } else { Ok(()) }
    })
    .await;
    for (i, state) in ["COMPLETED", "FAILED", "COMPLETED"].into_iter().enumerate() {
        let accepted = c.call("POST", "/run", &[], "").await;
        assert_eq!(accepted.0, 202);
        c.state(state).await;
        let node = c.get("/metrics/json").await.json();
        assert_eq!(node.as_array().unwrap().len(), 1);
        assert_eq!(node[0]["operations"]["success_count"], 3);
        assert_eq!(node[0].get("terminal").is_some(), i != 1);
        for path in ["/metrics/fleet/json", "/metrics/cluster/json"] {
            let reply = c.get(path).await;
            if i == 2 {
                assert_eq!(reply.0, 404);
                continue;
            }
            assert_eq!(reply.0, 200);
            let rows = reply.json();
            assert_eq!(rows.as_array().unwrap().len(), 1);
            assert_eq!(rows[0]["operations"]["success_count"], 8);
            assert_eq!(rows[0]["role"], "aggregate");
            assert_eq!(rows[0]["scope"], "fleet");
            assert_eq!(rows[0]["run_id"], node[0]["run_id"]);
            assert_eq!(rows[0]["partial"], i == 1);
            assert_eq!(rows[0].get("terminal").is_some(), i == 0);
        }
    }
    c.close(server).await;
}

#[tokio::test]
async fn fleet_without_entry_keeps_idle_node_metrics() {
    let root = tempfile::tempdir().unwrap();
    let (c, server) = start(config(&root), move |_, _, publish| {
        publish(json!({"scope":"fleet","step_id":"cleanup","terminal":true,
            "count_succ":8,"test_state":2,"state":"COMPLETED"}));
        // A later step can fail before publishing anything.
        Err("next step rejected".into())
    })
    .await;
    assert_eq!(c.call("POST", "/run", &[], "").await.0, 202);
    c.state("FAILED").await;
    for path in ["/metrics/json", "/metrics/json?verbose=1"] {
        let data = c.get(path).await.json();
        assert_eq!(data.as_array().unwrap().len(), 1);
        assert_eq!(data[0]["role"], "entry");
        assert_eq!(data[0]["test_state"], 0);
        assert_eq!(data[0]["run_id"], "");
        assert_eq!(data[0]["op_type"], "none");
        assert_eq!(data[0]["operations"]["success_count"], 0);
        assert!(data[0].get("terminal").is_none());
    }
    assert!(!c.get("/metrics").await.2.is_empty());
    for path in [
        "/metrics/fleet/json?verbose=1",
        "/metrics/cluster/json?verbose=true",
    ] {
        let data = c.get(path).await.json();
        assert_eq!(data[0]["operations"]["success_count"], 8);
        assert_eq!(data[0]["state"], "COMPLETED");
        assert_eq!(data[0]["diag_local_contexts"], 0);
        assert_eq!(data[0]["diag_distributed_contexts"], 0);
    }
    c.close(server).await;
}
