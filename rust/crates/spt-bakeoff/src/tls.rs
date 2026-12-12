//! Part B TLS 1.3 & PQC (`X25519MLKEM768` vs `x25519`) connectors (`T1`, `T2`, `T3`).
//!
//! Matches `NettyStorageDriverBase`:
//! - No-verify certificate verifier (`InsecureTrustManagerFactory` parity)
//! - Exact negotiated `protocol`, `cipher`, `group=`, and `stack=` logging once per step
//! - `pqcMode=require` offers `X25519MLKEM768` only (fails closed on classical-only server)
//! - `pqcMode=off` offers `x25519` only

use clap::ValueEnum;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{
    CryptoProvider, WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature,
};
use rustls::{ClientConfig, DigitallySignedStruct, NamedGroup, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TlsArm {
    None,
    T1,
    T2,
    T3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum PqcMode {
    Off,
    Prefer,
    Require,
}

impl PqcMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Prefer => "prefer",
            Self::Require => "require",
        }
    }
}

/// No-verify certificate chain verifier matching Java `InsecureTrustManagerFactory.INSTANCE`
/// and OpenSSL `SSL_VERIFY_NONE`: skips CA chain trust ONLY while STILL verifying TLS 1.2/1.3
/// `CertificateVerify` handshake signatures for full cryptographic work-equivalence (H5).
#[derive(Debug)]
struct InsecureVerifier {
    supported: WebPkiSupportedAlgorithms,
}

impl InsecureVerifier {
    fn new(provider: &CryptoProvider) -> Self {
        Self {
            supported: provider.signature_verification_algorithms,
        }
    }
}

impl ServerCertVerifier for InsecureVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.supported)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.supported)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported.supported_schemes()
    }
}

/// Unified async stream over plain TCP, rustls (`T1`/`T2`), or OpenSSL (`T3`).
pub enum BakeoffStream {
    Plain(TcpStream),
    Rustls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    #[cfg(feature = "openssl_tls")]
    OpenSsl(Box<tokio_openssl::SslStream<TcpStream>>),
}

impl AsyncRead for BakeoffStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Rustls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
            #[cfg(feature = "openssl_tls")]
            Self::OpenSsl(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for BakeoffStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Rustls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
            #[cfg(feature = "openssl_tls")]
            Self::OpenSsl(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write_vectored(cx, bufs),
            Self::Rustls(s) => Pin::new(s.as_mut()).poll_write_vectored(cx, bufs),
            #[cfg(feature = "openssl_tls")]
            Self::OpenSsl(s) => Pin::new(s.as_mut()).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Plain(s) => s.is_write_vectored(),
            Self::Rustls(_) => true,
            #[cfg(feature = "openssl_tls")]
            Self::OpenSsl(_) => false,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Rustls(s) => Pin::new(s.as_mut()).poll_flush(cx),
            #[cfg(feature = "openssl_tls")]
            Self::OpenSsl(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Rustls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            #[cfg(feature = "openssl_tls")]
            Self::OpenSsl(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

pub struct TlsClientState {
    pub arm: TlsArm,
    pub pqc_mode: PqcMode,
    pub sni: String,
    step_id: String,
    messages_log: PathBuf,
    rustls_connector: Option<TlsConnector>,
    #[cfg(feature = "openssl_tls")]
    openssl_connector: Option<openssl::ssl::SslConnector>,
    logged_once: AtomicBool,
}

impl TlsClientState {
    pub fn new(
        arm: TlsArm,
        pqc_mode: PqcMode,
        sni: String,
        step_id: String,
        messages_log: PathBuf,
    ) -> Result<Self, String> {
        match arm {
            TlsArm::None => Ok(Self {
                arm,
                pqc_mode,
                sni,
                step_id,
                messages_log,
                rustls_connector: None,
                #[cfg(feature = "openssl_tls")]
                openssl_connector: None,
                logged_once: AtomicBool::new(false),
            }),
            TlsArm::T1 => {
                let provider = build_t1_provider(pqc_mode)?;
                let verifier = Arc::new(InsecureVerifier::new(&provider));
                let mut cfg = ClientConfig::builder_with_provider(Arc::new(provider))
                    .with_protocol_versions(&[&rustls::version::TLS13])
                    .map_err(|e| format!("rustls TLS13 config failed: {e}"))?
                    .dangerous()
                    .with_custom_certificate_verifier(verifier)
                    .with_no_client_auth();
                cfg.resumption = rustls::client::Resumption::disabled();
                Ok(Self {
                    arm,
                    pqc_mode,
                    sni,
                    step_id,
                    messages_log,
                    rustls_connector: Some(TlsConnector::from(Arc::new(cfg))),
                    #[cfg(feature = "openssl_tls")]
                    openssl_connector: None,
                    logged_once: AtomicBool::new(false),
                })
            }
            TlsArm::T2 => {
                #[cfg(feature = "pure_rust_tls")]
                {
                    if pqc_mode == PqcMode::Require {
                        return Err(
                            "pqc_unsupported: rustls-rustcrypto does not support X25519MLKEM768"
                                .to_string(),
                        );
                    }
                    let mut provider = rustls_rustcrypto::provider();
                    if pqc_mode == PqcMode::Off {
                        provider
                            .kx_groups
                            .retain(|g| g.name() == NamedGroup::X25519);
                    }
                    let verifier = Arc::new(InsecureVerifier::new(&provider));
                    let mut cfg = ClientConfig::builder_with_provider(Arc::new(provider))
                        .with_protocol_versions(&[&rustls::version::TLS13])
                        .map_err(|e| format!("rustls-rustcrypto TLS13 config failed: {e}"))?
                        .dangerous()
                        .with_custom_certificate_verifier(verifier)
                        .with_no_client_auth();
                    cfg.resumption = rustls::client::Resumption::disabled();
                    Ok(Self {
                        arm,
                        pqc_mode,
                        sni,
                        step_id,
                        messages_log,
                        rustls_connector: Some(TlsConnector::from(Arc::new(cfg))),
                        #[cfg(feature = "openssl_tls")]
                        openssl_connector: None,
                        logged_once: AtomicBool::new(false),
                    })
                }
                #[cfg(not(feature = "pure_rust_tls"))]
                {
                    Err("T2 requires --features pure_rust_tls".to_string())
                }
            }
            TlsArm::T3 => {
                #[cfg(feature = "openssl_tls")]
                {
                    use openssl::ssl::{
                        SslConnector, SslMethod, SslOptions, SslVerifyMode, SslVersion,
                    };
                    let mut b = SslConnector::builder(SslMethod::tls_client())
                        .map_err(|e| format!("openssl builder failed: {e}"))?;
                    b.set_verify(SslVerifyMode::NONE);
                    b.set_options(SslOptions::NO_TICKET);
                    b.set_min_proto_version(Some(SslVersion::TLS1_3))
                        .map_err(|e| format!("openssl min proto: {e}"))?;
                    b.set_max_proto_version(Some(SslVersion::TLS1_3))
                        .map_err(|e| format!("openssl max proto: {e}"))?;
                    let groups = match pqc_mode {
                        PqcMode::Off => "X25519",
                        PqcMode::Prefer => "X25519MLKEM768:X25519",
                        PqcMode::Require => "X25519MLKEM768",
                    };
                    b.set_groups_list(groups).map_err(|e| {
                        format!(
                            "openssl set_groups_list({groups}) failed (OpenSSL 3.5+ required for ML-KEM): {e}"
                        )
                    })?;
                    Ok(Self {
                        arm,
                        pqc_mode,
                        sni,
                        step_id,
                        messages_log,
                        rustls_connector: None,
                        openssl_connector: Some(b.build()),
                        logged_once: AtomicBool::new(false),
                    })
                }
                #[cfg(not(feature = "openssl_tls"))]
                {
                    Err("T3 requires --features openssl_tls".to_string())
                }
            }
        }
    }

    fn record_negotiated_once(&self, proto: &str, cipher: &str, group: &str, stack: &str) {
        if self.logged_once.swap(true, Ordering::Relaxed) {
            return;
        }
        let ts = spt_core::format_spt_iso8601_utc(std::time::SystemTime::now());
        let line1 = format!(
            "{ts} | INFO | StorageDriver | main | {}: SSL/TLS PQC mode: {}",
            self.step_id,
            self.pqc_mode.as_str()
        );
        let line2 = format!(
            "{ts} | INFO | StorageDriver | main | {}: negotiated TLS protocol={proto}, cipher={cipher}, group={group}, stack={stack}",
            self.step_id
        );
        eprintln!("{line1}");
        eprintln!("{line2}");
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.messages_log)
        {
            let _ = writeln!(f, "{line1}");
            let _ = writeln!(f, "{line2}");
        }
    }

    pub async fn wrap(&self, tcp: TcpStream) -> io::Result<BakeoffStream> {
        match self.arm {
            TlsArm::None => Ok(BakeoffStream::Plain(tcp)),
            TlsArm::T1 | TlsArm::T2 => {
                let conn = self.rustls_connector.as_ref().expect("rustls configured");
                let server_name = ServerName::try_from(self.sni.clone())
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
                let stream = conn.connect(server_name, tcp).await?;
                if !self.logged_once.load(Ordering::Relaxed) {
                    let (_, info) = stream.get_ref();
                    let proto = match info.protocol_version() {
                        Some(rustls::ProtocolVersion::TLSv1_3) => "TLSv1.3".to_string(),
                        Some(rustls::ProtocolVersion::TLSv1_2) => "TLSv1.2".to_string(),
                        Some(v) => format!("{v:?}"),
                        None => "unknown".to_string(),
                    };
                    let cipher = info
                        .negotiated_cipher_suite()
                        .map(|c| format!("{:?}", c.suite()))
                        .unwrap_or_else(|| "unknown".into());
                    let group = info
                        .negotiated_key_exchange_group()
                        .map(|g| format_named_group(g.name()))
                        .unwrap_or_else(|| "unknown".into());
                    let stack = if self.arm == TlsArm::T1 {
                        "rustls-aws-lc"
                    } else {
                        "rustls-rustcrypto"
                    };
                    self.record_negotiated_once(&proto, &cipher, &group, stack);
                }
                Ok(BakeoffStream::Rustls(Box::new(stream)))
            }
            TlsArm::T3 => {
                #[cfg(feature = "openssl_tls")]
                {
                    let conn = self.openssl_connector.as_ref().expect("openssl configured");
                    let cfg = conn
                        .configure()
                        .map_err(|e| io::Error::other(e.to_string()))?;
                    let ssl = cfg
                        .into_ssl(&self.sni)
                        .map_err(|e| io::Error::other(e.to_string()))?;
                    let mut stream = tokio_openssl::SslStream::new(ssl, tcp)
                        .map_err(|e| io::Error::other(e.to_string()))?;
                    Pin::new(&mut stream)
                        .connect()
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))?;
                    if !self.logged_once.load(Ordering::Relaxed) {
                        let ssl_ref = stream.ssl();
                        let proto = ssl_ref.version_str();
                        let cipher = ssl_ref
                            .current_cipher()
                            .map(|c| c.name())
                            .unwrap_or("unknown");
                        let group = openssl_negotiated_group(ssl_ref);
                        self.record_negotiated_once(proto, cipher, &group, "openssl");
                    }
                    Ok(BakeoffStream::OpenSsl(Box::new(stream)))
                }
                #[cfg(not(feature = "openssl_tls"))]
                {
                    Err(io::Error::other("openssl_tls feature disabled"))
                }
            }
        }
    }
}

fn build_t1_provider(pqc_mode: PqcMode) -> Result<CryptoProvider, String> {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    let kx = match pqc_mode {
        PqcMode::Off => vec![rustls::crypto::aws_lc_rs::kx_group::X25519],
        PqcMode::Prefer => vec![
            rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768,
            rustls::crypto::aws_lc_rs::kx_group::X25519,
            rustls::crypto::aws_lc_rs::kx_group::SECP256R1,
        ],
        PqcMode::Require => vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768],
    };
    provider.kx_groups = kx;
    Ok(provider)
}

fn format_named_group(g: NamedGroup) -> String {
    match g {
        NamedGroup::X25519 => "x25519".to_string(),
        NamedGroup::X25519MLKEM768 => "X25519MLKEM768".to_string(),
        NamedGroup::secp256r1 => "secp256r1".to_string(),
        NamedGroup::secp384r1 => "secp384r1".to_string(),
        other => format!("{other:?}"),
    }
}

#[cfg(feature = "openssl_tls")]
fn openssl_negotiated_group(ssl: &openssl::ssl::SslRef) -> String {
    use foreign_types_shared::ForeignTypeRef;
    use std::ffi::CStr;

    const SSL_CTRL_GET_NEGOTIATED_GROUP: libc::c_int = 134;
    unsafe extern "C" {
        fn SSL_group_to_name(ssl: *mut openssl_sys::SSL, id: libc::c_int) -> *const libc::c_char;
    }

    let ptr = ssl.as_ptr();
    // SAFETY: `ptr` is a valid OpenSSL `SSL*` owned by `ssl` for the duration of this call.
    let nid = unsafe {
        openssl_sys::SSL_ctrl(ptr, SSL_CTRL_GET_NEGOTIATED_GROUP, 0, std::ptr::null_mut())
    } as libc::c_int;
    if nid <= 0 {
        return "unknown".to_string();
    }
    // SAFETY: `SSL_group_to_name` returns a static NUL-terminated string or NULL.
    let name_ptr = unsafe { SSL_group_to_name(ptr, nid) };
    if name_ptr.is_null() {
        return format!("nid:{nid}");
    }
    // SAFETY: non-null C string returned by OpenSSL.
    unsafe { CStr::from_ptr(name_ptr) }
        .to_string_lossy()
        .into_owned()
}
