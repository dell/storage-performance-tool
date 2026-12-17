//! Single-endpoint path-style S3 requests for a Tokio current-thread shard.
//! Build a configuration once before starting workers to share TLS trust and
//! session state. Each client owns a single sequential HTTP connection.

mod config;
mod signing;

use serde_json::Value;
use signing::{Credentials, Signer};
use std::sync::Arc;
use std::time::SystemTime;

#[derive(Clone)]
pub struct ClientConfig {
    endpoint: spt_http::Endpoint,
    credentials: Arc<Credentials>,
    location: Arc<[u8]>,
}

impl ClientConfig {
    /// One line for each distinct TLS negotiation across all clients and
    /// reconnects using this configuration. Inspect after the step has ended.
    pub fn tls_evidence(&self) -> Vec<String> {
        self.endpoint.tls_evidence()
    }

    pub fn client(&self) -> Client {
        Client {
            config: self.clone(),
            connection: self.endpoint.connection(),
            signer: Signer::default(),
            latency_us: 0,
            ttfb_us: 0,
            path: String::with_capacity(256),
            head: String::with_capacity(768),
        }
    }
}

pub struct Client {
    config: ClientConfig,
    connection: spt_http::Connection,
    signer: Signer,
    latency_us: u64,
    ttfb_us: u64,
    path: String,
    head: String,
}

impl Client {
    pub fn from_config(config: &Value) -> Result<Self, String> {
        Ok(ClientConfig::from_config(config)?.client())
    }

    pub async fn connect(&mut self) -> Result<(), String> {
        self.connection.connect().await
    }

    pub fn tls_evidence(&self) -> Option<&str> {
        self.connection.tls_evidence()
    }

    /// Time from request flush to the first byte of the last response.
    pub fn latency_us(&self) -> u64 {
        self.latency_us
    }

    /// Time from starting HTTP writes to the first byte of the last response.
    pub fn ttfb_us(&self) -> u64 {
        self.ttfb_us
    }

    /// Return false only for an explicit 404. Never turn access denial,
    /// redirects or an unavailable target into a provisioning attempt.
    pub async fn bucket_exists(&mut self, path: &str) -> Result<bool, String> {
        match self.send("HEAD", path, &[]).await?.status {
            200 => Ok(true),
            404 => Ok(false),
            status => Err(format!("S3 HEAD returned HTTP {status}")),
        }
    }

    /// Pass the raw UTF-8 path, including the bucket, with no pre-escaping.
    /// A PUT to /bucket with an empty body provisions it. Return object bytes
    /// only, excluding HTTP framing, error bodies and bucket setup XML.
    pub async fn request(&mut self, method: &str, path: &str, body: &[u8]) -> Result<u64, String> {
        let response = self.send(method, path, body).await?;
        match (method, response.status) {
            ("HEAD", 200) => Ok(0),
            ("GET", 200) => Ok(response.bytes),
            ("PUT", 200 | 201 | 204) => Ok(body.len() as u64),
            ("DELETE", 200 | 204) => Ok(0),
            _ => Err(format!("S3 {method} returned HTTP {}", response.status)),
        }
    }

    async fn send(
        &mut self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<spt_http::Response, String> {
        self.latency_us = 0;
        self.ttfb_us = 0;
        let target = path.strip_prefix('/').ok_or("expected /bucket/key")?;
        let (bucket, key) = target
            .split_once('/')
            .map_or((target, None), |(b, k)| (b, Some(k)));
        if bucket.is_empty()
            || bucket.len() > 255
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
        {
            return Err("invalid S3 bucket name".into());
        }
        let valid = match key {
            None => matches!(method, "PUT" | "HEAD") && body.is_empty(),
            Some(key) => {
                (1..=1024).contains(&key.len())
                    && (method == "PUT" || (matches!(method, "GET" | "DELETE") && body.is_empty()))
            }
        };
        if !valid {
            return Err("expected an S3 object PUT, GET, DELETE or bucket HEAD/PUT".into());
        }
        encode(path, &mut self.path);
        let payload = if key.is_none() && method == "PUT" {
            &self.config.location
        } else {
            body
        };
        self.signer.headers(
            &self.config.credentials,
            method,
            &self.path,
            payload.len(),
            SystemTime::now(),
            &mut self.head,
        );
        let response = self
            .connection
            .request(self.head.as_bytes(), payload)
            .await?;
        self.latency_us = response.latency_us;
        self.ttfb_us = response.ttfb_us;
        Ok(response)
    }
}

fn encode(path: &str, out: &mut String) {
    const HEX: &[u8] = b"0123456789ABCDEF";
    out.clear();
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~/".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[(b >> 4) as usize]));
            out.push(char::from(HEX[(b & 15) as usize]));
        }
    }
}
