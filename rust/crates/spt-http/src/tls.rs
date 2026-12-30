use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, NamedGroup, RootCertStore, version};
use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::{TlsConnector, client::TlsStream};

/// A verified rustls configuration shared across connections. No global
/// provider installation, insecure verifier, or plaintext fallback.
#[derive(Clone)]
pub struct Tls {
    connector: TlsConnector,
    require_hybrid: bool,
}

/// Configurations that this thread makes while one of these lives share a
/// single read of the platform trust store, which takes milliseconds. Hold it
/// only for work that makes many of them. All others read the store anew.
pub struct SharedTrust(PhantomData<*const ()>);

#[derive(Default)]
struct Shared {
    holders: usize,
    roots: Option<Arc<RootCertStore>>,
}

thread_local! {
    static SHARED: RefCell<Shared> = RefCell::default();
}

impl SharedTrust {
    pub fn hold() -> Self {
        SHARED.with_borrow_mut(|shared| shared.holders += 1);
        Self(PhantomData)
    }
}

impl Drop for SharedTrust {
    fn drop(&mut self) {
        SHARED.with_borrow_mut(|shared| {
            shared.holders -= 1;
            if shared.holders == 0 {
                shared.roots = None;
            }
        });
    }
}

fn native_roots() -> Arc<RootCertStore> {
    SHARED.with_borrow_mut(|shared| {
        if let Some(roots) = &shared.roots {
            return roots.clone();
        }
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        let roots = Arc::new(roots);
        if shared.holders > 0 {
            shared.roots = Some(roots.clone());
        }
        roots
    })
}

impl Tls {
    /// Trust the certificates of the platform. Call this at step setup,
    /// outside the shard loop.
    pub fn native(mode: &str, groups: &[&str], protocols: &[&str]) -> Result<Self, String> {
        Self::new(mode, groups, protocols, native_roots())
    }

    fn new(
        mode: &str,
        groups: &[&str],
        protocols: &[&str],
        roots: Arc<RootCertStore>,
    ) -> Result<Self, String> {
        if roots.is_empty() {
            return Err("no trusted TLS certificates available".into());
        }
        let mode = mode.trim().to_ascii_lowercase();
        let require_hybrid = mode == "require";
        if !matches!(mode.as_str(), "off" | "prefer" | "require") {
            return Err("expected TLS pqcMode off, prefer or require".into());
        }
        let mut versions = Vec::new();
        for protocol in protocols {
            match protocol.trim() {
                "TLSv1.3" => versions.push(&version::TLS13),
                "TLSv1.2" if require_hybrid => continue,
                "TLSv1.2" => versions.push(&version::TLS12),
                _ => return Err("unsupported TLS protocol".into()),
            }
        }
        let mut provider = default_provider();
        provider.kx_groups.clear();
        for group in groups {
            let group = match group.trim().to_ascii_lowercase().as_str() {
                "x25519mlkem768" => kx_group::X25519MLKEM768,
                "x25519" => kx_group::X25519,
                "secp256r1" => kx_group::SECP256R1,
                "secp384r1" => kx_group::SECP384R1,
                _ => return Err("unsupported TLS named group".into()),
            };
            let hybrid = group.name() == NamedGroup::X25519MLKEM768;
            if (hybrid && mode == "off") || (!hybrid && require_hybrid) {
                continue;
            }
            if provider.kx_groups.iter().any(|g| g.name() == group.name()) {
                return Err("duplicate TLS named group".into());
            }
            provider.kx_groups.push(group);
        }
        if versions.is_empty() || provider.kx_groups.is_empty() {
            return Err("no TLS protocol or named group compatible with pqcMode".into());
        }
        let config = ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&versions)
            .map_err(|_| "incompatible TLS configuration")?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Self {
            connector: Arc::new(config).into(),
            require_hybrid,
        })
    }

    pub(super) async fn connect(
        &self,
        name: ServerName<'static>,
        tcp: TcpStream,
    ) -> Result<TlsStream<TcpStream>, &'static str> {
        let stream = self
            .connector
            .connect(name, tcp)
            .await
            .map_err(|_| "TLS handshake or server certificate verification failed")?;
        if self.require_hybrid
            && stream
                .get_ref()
                .1
                .negotiated_key_exchange_group()
                .is_none_or(|group| group.name() != NamedGroup::X25519MLKEM768)
        {
            return Err("TLS handshake did not negotiate X25519MLKEM768");
        }
        Ok(stream)
    }
}

pub(super) fn evidence(info: &rustls::ClientConnection) -> String {
    let protocol = match info.protocol_version() {
        Some(rustls::ProtocolVersion::TLSv1_3) => "TLSv1.3",
        Some(rustls::ProtocolVersion::TLSv1_2) => "TLSv1.2",
        _ => "unknown",
    };
    let group = match info.negotiated_key_exchange_group().map(|g| g.name()) {
        Some(NamedGroup::X25519MLKEM768) => "X25519MLKEM768",
        Some(NamedGroup::X25519) => "x25519",
        Some(NamedGroup::secp256r1) => "secp256r1",
        Some(NamedGroup::secp384r1) => "secp384r1",
        _ => "unknown",
    };
    let cipher = info
        .negotiated_cipher_suite()
        .map(|suite| format!("{:?}", suite.suite()))
        .unwrap_or_else(|| "unknown".into());
    format!(
        "negotiated TLS protocol={protocol}, cipher={cipher}, group={group}, stack=rustls-aws-lc"
    )
}
