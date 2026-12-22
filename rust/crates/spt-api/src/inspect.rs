//! Bounded, read-only probes of the v5 and native REST endpoints.
use axum::{
    body::{Body, Bytes, to_bytes},
    http::{HeaderValue, Request, header},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, de::DeserializeOwned};
use std::{net::IpAddr, time::Duration};
use tokio::{
    net::TcpStream,
    task::JoinSet,
    time::{Instant, timeout_at},
};

const BODY_LIMIT: usize = 1024 * 1024;

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Ready {
    pub ready: bool,
    pub status: String,
    pub role: String,
    pub node_id: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Run {
    pub state: String,
    pub message: String,
    pub progress: Option<f64>,
    pub run_id: Option<i64>,
    #[serde(rename = "runId")]
    pub legacy_id: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Metrics {
    pub test_state: i64,
    pub completion_percent: i64,
    pub overall_completion_percent: i64,
    pub unbounded: bool,
    pub sample_ts: String,
    pub operations: Operations,
    pub bandwidth: Bandwidth,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Operations {
    pub success_rate_last: f64,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Bandwidth {
    pub bytes_rate_last: f64,
}

pub struct Report {
    pub code: u16,
    pub ready: Ready,
    pub run: Result<Run, String>,
    pub health: Result<(), String>,
    pub metrics: Result<Metrics, String>,
}

/// One deadline for the entire host list, including name resolution and bodies.
pub struct Inspector {
    deadline: Instant,
    token: Option<HeaderValue>,
}

impl Inspector {
    pub fn new(token: Option<&str>) -> Result<Self, &'static str> {
        let token = token
            .map(|value| {
                if !super::valid_token(value) {
                    return Err("invalid SPT_API_TOKEN");
                }
                let mut header = HeaderValue::from_str(&format!("Bearer {value}"))
                    .map_err(|_| "invalid SPT_API_TOKEN")?;
                header.set_sensitive(true);
                Ok(header)
            })
            .transpose()?;
        Ok(Self {
            deadline: Instant::now() + Duration::from_secs(5),
            token,
        })
    }

    pub async fn inspect(&self, host: &str, port: u16) -> Result<Report, String> {
        let (code, body) = self.get(host, port, "/ready").await?;
        let mut ready: Ready = decode_or_empty(&body)?;
        ready.ready |= code == 200;
        if ready.status.is_empty() {
            ready.status = if code == 503 { "starting" } else { "ready" }.into();
        }
        let health = self
            .get(host, port, "/health")
            .await
            .and_then(|(_, body)| decode_or_empty::<Ready>(&body).map(|_| ()));
        let run = self
            .get(host, port, "/status")
            .await
            .and_then(|(code, body)| {
                if code == 404 {
                    Ok(Run {
                        state: "IDLE".into(),
                        message: "No test running".into(),
                        ..Run::default()
                    })
                } else {
                    decode_object(&body)
                }
            });
        let metrics = self
            .get(host, port, "/metrics/json")
            .await
            .and_then(|(_, body)| {
                serde_json::from_slice::<Vec<Metrics>>(&body)
                    .map_err(|_| "invalid JSON response")?
                    .into_iter()
                    .next()
                    .ok_or_else(|| "metrics/json response empty".into())
            });
        Ok(Report {
            code,
            ready,
            health,
            run,
            metrics,
        })
    }

    async fn get(&self, host: &str, port: u16, path: &'static str) -> Result<(u16, Bytes), String> {
        let now = Instant::now();
        if now >= self.deadline {
            return Err("status deadline exceeded".into());
        }
        let deadline = self.deadline.min(now + Duration::from_secs(3));
        timeout_at(deadline, self.request(host, port, path))
            .await
            .map_err(|_| "request timed out")?
    }

    async fn request(
        &self,
        host: &str,
        port: u16,
        path: &'static str,
    ) -> Result<(u16, Bytes), String> {
        let ip = host.parse::<IpAddr>().ok();
        let authority = if matches!(ip, Some(IpAddr::V6(_))) {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let mut request = Request::get(path)
            .header(header::HOST, authority)
            .header(header::CONNECTION, "close")
            .body(Body::empty())
            .map_err(|_| "invalid HTTP request")?;
        if let Some(token) = &self.token {
            if !ip.is_some_and(|ip| ip.is_loopback()) {
                return Err("authentication requires a loopback address".into());
            }
            request
                .headers_mut()
                .insert(header::AUTHORIZATION, token.clone());
        }

        // Direct connection per probe. No proxy, redirect or connection pool.
        let socket = TcpStream::connect((host, port))
            .await
            .map_err(|_| "connection failed")?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(socket))
            .await
            .map_err(|_| "HTTP handshake failed")?;
        // Dropping the set aborts the driver even if the peer stalls mid-body.
        let mut driver = JoinSet::new();
        driver.spawn(connection);
        let response = sender
            .send_request(request)
            .await
            .map_err(|_| "HTTP request failed")?;
        let code = response.status().as_u16();
        match (path, code) {
            (_, 200) | ("/ready", 503) => {}
            ("/status", 404) => return Ok((code, Bytes::new())),
            (_, 401) => return Err("HTTP 401, authentication required or token rejected".into()),
            _ => return Err(format!("unexpected status {code} from {path}")),
        }
        let body = to_bytes(Body::new(response.into_body()), BODY_LIMIT)
            .await
            .map_err(|_| "incomplete or oversized response")?;
        Ok((code, body))
    }
}

fn decode_or_empty<T: DeserializeOwned + Default>(body: &[u8]) -> Result<T, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        Ok(T::default())
    } else {
        decode_object(body)
    }
}

fn decode_object<T: DeserializeOwned>(body: &[u8]) -> Result<T, String> {
    // Serde also accepts positional arrays for structs. An empty array must
    // never become a successful /ready reply via the default field values.
    if !body.trim_ascii_start().starts_with(b"{") {
        return Err("invalid JSON response".into());
    }
    serde_json::from_slice(body).map_err(|_| "invalid JSON response".into())
}
