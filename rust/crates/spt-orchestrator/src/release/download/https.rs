//! Files of a release, only from GitHub and where it stores them. Neither the
//! URL of a redirect nor what an error says may be exposed in diagnostics.
use super::Result;
use spt_web::{Error, Get, StatusCode, Url};

const MAX_REDIRECTS: usize = 4;

pub(super) struct Client(pub(super) spt_web::Client);

impl Client {
    pub(super) fn new() -> Self {
        Self(spt_web::Client::new("spt-native-worker"))
    }

    pub(super) async fn get(&self, url: &str, limit: usize) -> Result<Vec<u8>> {
        let get = Get {
            url: &Url::parse(url).map_err(|_| "invalid worker release URL")?,
            headers: &[],
            most: limit,
            redirects: MAX_REDIRECTS,
            allowed: &is_known,
        };
        let answer = self.0.get(&get).await.map_err(|error| match error {
            Error::Redirect => "invalid worker release redirect",
            Error::NoCertificates => "no trusted TLS certificates for worker download",
            Error::Connect => "cannot connect to worker release host",
            Error::Proxy => "cannot reach worker release host through the proxy",
            Error::Tls => "worker release TLS verification failed",
            Error::Protocol => "worker release request failed",
            Error::Incomplete => "incomplete worker release response",
            Error::TooLarge(_) => "worker release asset too large",
        })?;
        match answer.status {
            StatusCode::OK => Ok(answer.body),
            StatusCode::NOT_FOUND => Err("worker release asset not found"),
            _ => Err("unexpected worker release response"),
        }
    }
}

/// Only the release origin and its asset CDNs, on the usual port.
fn is_known(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    url.scheme() == "https"
        && url.port().is_none()
        && matches!(
            host,
            "github.com" | "release-assets.githubusercontent.com" | "objects.githubusercontent.com"
        )
}
