#![doc = include_str!("../README.md")]
mod directory;
mod logs;
mod metrics;
mod run;

use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header, uri::Authority},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use directory::Directory;
use hyper::server::conn::http1;
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use serde_json::{Value, json};
use spt_build_info::EngineBuildInfo;
use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::watch, task::JoinSet, time::timeout};

pub use run::RunRequest;
/// Replace the current run's metrics with a public JSON object or array of rows.
pub type Publisher = Arc<dyn Fn(Value) + Send + Sync>;
type Worker = dyn Fn(RunRequest, Arc<AtomicBool>, Publisher) -> Result<(), String> + Send + Sync;

/// Immutable startup inputs. The token and worker's raw inputs are never part of /config.
pub struct ApiConfig {
    pub bind: SocketAddr,
    pub bearer_token: Option<String>,
    pub version: EngineBuildInfo,
    pub schema: Value,
    pub redacted_config: Value,
    pub log_root: PathBuf,
}

impl ApiConfig {
    pub fn new(
        version: EngineBuildInfo,
        schema: Value,
        redacted_config: Value,
        log_root: impl Into<PathBuf>,
    ) -> Self {
        Self {
            bind: (Ipv4Addr::LOCALHOST, 9999).into(),
            bearer_token: None,
            version,
            schema,
            redacted_config,
            log_root: log_root.into(),
        }
    }

    fn validate_auth(&self) -> io::Result<()> {
        let valid = match &self.bearer_token {
            None => self.bind.ip().is_loopback(),
            Some(token) => {
                let raw = token.trim_end_matches('=');
                !raw.is_empty()
                    && raw
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-._~+/".contains(&c))
            }
        };
        if !valid {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a valid bearer token is required for non-loopback binds or when authentication is enabled",
            ));
        }
        Ok(())
    }
}

struct Node {
    version: EngineBuildInfo,
    schema: Value,
    config: Value,
    identity: Value,
    logs: Directory,
    worker: Option<Arc<Worker>>,
    run: Mutex<run::Slot>,
    shutdown: watch::Sender<bool>,
}

type Shared = Arc<Node>;

/// A validated, bound listener. Drive it on the control-plane Tokio runtime.
pub struct Server {
    listener: TcpListener,
    node: Shared,
    app: Router,
}

impl Server {
    pub async fn bind(
        config: ApiConfig,
        worker: impl Fn(RunRequest, Arc<AtomicBool>, Publisher) -> Result<(), String>
        + Send
        + Sync
        + 'static,
    ) -> io::Result<Self> {
        Self::listen(config, Some(Arc::new(worker))).await
    }

    /// Expose read-only monitoring for one externally managed run.
    pub async fn bind_metrics(config: ApiConfig, run_id: i64) -> io::Result<(Self, Publisher)> {
        let server = Self::listen(config, None).await?;
        let (_, publish) = server
            .node
            .run
            .lock()
            .unwrap()
            .begin(&server.node, run_id, "");
        Ok((server, publish))
    }

    async fn listen(mut config: ApiConfig, worker: Option<Arc<Worker>>) -> io::Result<Self> {
        config.validate_auth()?;
        let listener = TcpListener::bind(config.bind).await?;
        let addr = listener.local_addr()?;
        std::fs::create_dir_all(&config.log_root)?;
        let logs = Directory::root(&config.log_root)?;
        redact(&mut config.redacted_config);
        let mut identity = json!({"scope":"node", "role":"worker", "node_id":addr.to_string()});
        for (key, path) in [
            ("node_id", "/output/metrics/node/id"),
            ("node_id", "/run/node/id"),
            ("cluster_id", "/run/cluster/id"),
        ] {
            if let Some(id) = config
                .redacted_config
                .pointer(path)
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            {
                identity[key] = json!(id);
            }
        }
        let node = Arc::new(Node {
            version: config.version,
            schema: config.schema,
            config: config.redacted_config,
            identity,
            logs,
            worker,
            run: Mutex::new(run::Slot::new()),
            shutdown: watch::channel(false).0,
        });
        let app = Router::new()
            .route("/status", get(run::status))
            .route(
                "/version",
                get(async |State(node): State<Shared>| Json(node.version.clone())),
            )
            .route("/health", get(health))
            .route("/ready", get(ready))
            .route(
                "/config",
                get(async |State(node): State<Shared>, headers| {
                    config_response(headers, &node.config)
                }),
            )
            .route(
                "/config/schema",
                get(async |State(node): State<Shared>, headers| {
                    config_response(headers, &node.schema)
                }),
            )
            .route("/metrics", get(metrics::prometheus))
            .route("/metrics/json", get(metrics::node))
            .route("/metrics/fleet/json", get(metrics::no_fleet))
            .route("/metrics/cluster/json", get(metrics::no_fleet))
            .route("/logs", get(logs::names))
            .route("/logs/", get(logs::names))
            .route("/logs/{step}/{name}", get(logs::fetch));
        let app = if node.worker.is_some() {
            app.route(
                "/run",
                post(run::start)
                    .head(run::head)
                    .get(run::check)
                    .delete(run::stop),
            )
            .route("/shutdown", post(shutdown))
        } else {
            app
        };
        let app = app
            .layer(middleware::from_fn_with_state(
                config.bearer_token.map(Arc::<str>::from),
                authorize,
            ))
            .with_state(node.clone());
        Ok(Self {
            listener,
            node,
            app,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Stop on POST /shutdown or the supplied signal. Always await the worker's cleanup.
    pub async fn serve(self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        // An aborted serving task cannot await cleanup. Still tell the blocking
        // worker to exit so dropping the runtime cannot strand it.
        struct CancelOnDrop<'a>(&'a Node);
        impl Drop for CancelOnDrop<'_> {
            fn drop(&mut self) {
                self.0.close();
            }
        }
        let cancel = CancelOnDrop(&self.node);
        let mut stop = self.node.shutdown.subscribe();
        let mut clients = JoinSet::new();
        tokio::pin!(shutdown);
        // Bound live HTTP connections and stop reading stalled clients on shutdown.
        let result = loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => break Ok(()),
                _ = stop.changed() => break Ok(()),
                Some(_) = clients.join_next(), if !clients.is_empty() => (),
                incoming = self.listener.accept(), if clients.len() < 64 => {
                    let (socket, _) = match incoming {
                        Ok(pair) => pair,
                        Err(e) if matches!(e.kind(), io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset | io::ErrorKind::Interrupted) => continue,
                        Err(e) => break Err(e),
                    };
                    let service = TowerToHyperService::new(self.app.clone());
                    let mut signal = stop.clone();
                    clients.spawn(async move {
                        let connection = http1::Builder::new().serve_connection(TokioIo::new(socket), service);
                        tokio::pin!(connection);
                        tokio::select! {
                            _ = &mut connection => (),
                            _ = signal.changed() => {
                                connection.as_mut().graceful_shutdown();
                                let _ = timeout(Duration::from_secs(2), connection).await;
                            }
                            _ = tokio::time::sleep(Duration::from_secs(60)) => (),
                        }
                    });
                }
            }
        };
        drop(self.listener);
        drop(cancel);
        while clients.join_next().await.is_some() {}
        let worker = self.node.run.lock().unwrap().worker.take();
        if let Some(worker) = worker {
            worker
                .await
                .map_err(|_| io::Error::other("run task failed"))?;
        }
        result
    }
}

impl Node {
    fn close(&self) {
        // Serialize shutdown with the last admission check, including slow uploads.
        let run = self.run.lock().unwrap();
        self.shutdown.send_replace(true);
        run.cancel();
    }
}

async fn shutdown(State(node): State<Shared>) -> impl IntoResponse {
    node.close();
    (StatusCode::ACCEPTED, Json(json!({"accepted":true})))
}

async fn authorize(State(token): State<Option<Arc<str>>>, req: Request, next: Next) -> Response {
    let headers = req.headers();
    if let Some(token) = token {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let valid = values
            .next()
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split_once(' '))
            .is_some_and(|(scheme, value)| {
                scheme.eq_ignore_ascii_case("bearer")
                    && bool::from(token.as_bytes().ct_eq(value.as_bytes()))
            });
        if !valid || values.next().is_some() {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer")],
            )
                .into_response();
        }
    } else {
        // A local browser must not turn a cross-origin form or DNS rebinding
        // request into an unauthenticated scenario submission.
        let local = headers
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.parse::<Authority>().ok())
            .is_some_and(|a| {
                a.host().eq_ignore_ascii_case("localhost")
                    || a.host()
                        .trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            });
        if !local || headers.contains_key(header::ORIGIN) {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    let mut response = next.run(req).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
}

async fn health(State(node): State<Shared>) -> Json<Value> {
    let mut data = node.identity.clone();
    data["status"] = json!("ok");
    Json(data)
}

async fn ready(State(node): State<Shared>) -> impl IntoResponse {
    let mut data = node.identity.clone();
    let ready = !*node.shutdown.borrow();
    data["ready"] = json!(ready);
    data["status"] = json!(if ready { "ready" } else { "stopping" });
    (
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(data),
    )
}

fn config_response(headers: HeaderMap, value: &Value) -> Response {
    if headers
        .get(header::ACCEPT)
        .and_then(|s| s.to_str().ok())
        .is_some_and(|s| s.starts_with("application/json") || s.starts_with("text/json"))
    {
        return Json(value).into_response();
    }
    match serde_yaml_ng::to_string(value) {
        Ok(body) => ([(header::CONTENT_TYPE, "application/yaml")], body).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

// Defense in depth for Java credential leaves, including mixed-case HTTP headers.
fn redact(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, v) in map {
                if matches!(
                    key.to_ascii_lowercase().as_str(),
                    "uid"
                        | "secret"
                        | "token"
                        | "password"
                        | "authorization"
                        | "proxy-authorization"
                        | "cookie"
                        | "x-amz-security-token"
                        | "x-auth-token"
                        | "scenario"
                ) {
                    if !v.is_null() && v != "" {
                        *v = json!("***");
                    }
                } else {
                    redact(v);
                }
            }
        }
        Value::Array(list) => list.iter_mut().for_each(redact),
        _ => (),
    }
}
