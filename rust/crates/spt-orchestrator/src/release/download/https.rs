//! Direct GETs only. Neither the caller's credentials nor signed redirect
//! URLs should be exposed in diagnostics.
use super::Result;
use http_body_util::{BodyExt, Empty};
use hyper::{
    Request, StatusCode, Uri,
    body::{Body, Bytes},
    client::conn::http1,
    header,
};
use hyper_util::rt::TokioIo;
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use tokio::{net::TcpStream, task::JoinSet};
use tokio_rustls::TlsConnector;

const INVALID_LOCATION: &str = "invalid worker release redirect";
const MAX_REDIRECTS: usize = 4;

pub(super) struct Client {
    tls: TlsConnector,
    #[cfg(test)]
    pub(super) loopback: Option<std::net::SocketAddr>,
}

impl Client {
    pub(super) fn native() -> Result<Self> {
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        Self::new(roots)
    }

    pub(super) fn new(roots: RootCertStore) -> Result<Self> {
        if roots.is_empty() {
            return Err("no trusted TLS certificates for worker download");
        }
        let config = ClientConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_safe_default_protocol_versions()
        .map_err(|_| "cannot configure worker download TLS")?
        .with_root_certificates(roots)
        .with_no_client_auth();
        Ok(Self {
            tls: TlsConnector::from(std::sync::Arc::new(config)),
            #[cfg(test)]
            loopback: None,
        })
    }

    pub(super) async fn get(&self, url: &str, limit: usize) -> Result<Vec<u8>> {
        let mut uri: Uri = url.parse().map_err(|_| "invalid worker release URL")?;
        let mut redirects = 0;
        loop {
            let host = authority(&uri)?;
            let request = Request::get(uri.path_and_query().ok_or(INVALID_LOCATION)?.as_str())
                .header(header::HOST, host)
                .header(header::USER_AGENT, "spt-native-worker")
                .header(header::CONNECTION, "close")
                .body(Empty::<Bytes>::new())
                .map_err(|_| INVALID_LOCATION)?;
            let socket = self.connect(host).await?;
            let (mut sender, connection) = http1::handshake(TokioIo::new(socket))
                .await
                .map_err(|_| "worker download HTTP handshake failed")?;
            let mut driver = JoinSet::new();
            driver.spawn(connection);
            let response = sender
                .send_request(request)
                .await
                .map_err(|_| "worker release request failed")?;
            match response.status() {
                StatusCode::OK => {
                    let mut body = response.into_body();
                    let length = body.size_hint().lower();
                    if length > limit as u64 {
                        return Err("worker release asset too large");
                    }
                    let mut bytes = Vec::with_capacity(length as usize);
                    while let Some(frame) = body.frame().await {
                        let frame = frame.map_err(|_| "incomplete worker release response")?;
                        if let Some(chunk) = frame.data_ref() {
                            if chunk.len() > limit - bytes.len() {
                                return Err("worker release asset too large");
                            }
                            bytes.extend_from_slice(chunk);
                        }
                    }
                    return Ok(bytes);
                }
                StatusCode::MOVED_PERMANENTLY
                | StatusCode::FOUND
                | StatusCode::SEE_OTHER
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT => {
                    if redirects == MAX_REDIRECTS {
                        return Err(INVALID_LOCATION);
                    }
                    redirects += 1;
                    let mut locations = response.headers().get_all(header::LOCATION).iter();
                    let next = locations.next().ok_or(INVALID_LOCATION)?;
                    if locations.next().is_some() {
                        return Err(INVALID_LOCATION);
                    }
                    uri = Uri::try_from(next.as_bytes()).map_err(|_| INVALID_LOCATION)?;
                }
                StatusCode::NOT_FOUND => return Err("worker release asset not found"),
                _ => return Err("unexpected worker release response"),
            }
        }
    }

    async fn connect(&self, host: &str) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let name = ServerName::try_from(host.to_owned()).map_err(|_| INVALID_LOCATION)?;
        let tcp = async {
            #[cfg(test)]
            if let Some(addr) = self.loopback {
                return TcpStream::connect(addr).await;
            }
            TcpStream::connect((host, 443)).await
        }
        .await
        .map_err(|_| "cannot connect to worker release host")?;
        self.tls
            .connect(name, tcp)
            .await
            .map_err(|_| "worker release TLS verification failed")
    }
}

fn authority(uri: &Uri) -> Result<&str> {
    // Compare the complete authority so userinfo, ports and suffix lookalikes
    // cannot change the destination. Only the release origin and asset CDNs.
    let name = uri.authority().ok_or(INVALID_LOCATION)?.as_str();
    if uri.scheme_str() == Some("https")
        && matches!(
            name,
            "github.com" | "release-assets.githubusercontent.com" | "objects.githubusercontent.com"
        )
    {
        Ok(name)
    } else {
        Err(INVALID_LOCATION)
    }
}
