use std::time::Duration;

use rustls::{RootCertStore, pki_types::CertificateDer};
use spt_build_info::EngineBuildInfo;
use tokio::time::timeout;
use tonic::{
    Request,
    transport::{Channel, ClientTlsConfig, Endpoint},
};

use super::wire::{Command, OpenRequest, worker_client::WorkerClient};
use super::{
    AUTH, Contact, LaunchKey, MESSAGE_LIMIT, PROTOCOL, RPC_TIMEOUT, check_peer, encode, valid_lease,
};

pub(super) async fn connect(contact: &Contact) -> Result<WorkerClient<Channel>, &'static str> {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(contact.certificate_der.clone()))
        .map_err(|_| "invalid launch certificate")?;
    let tls = ClientTlsConfig::new()
        .domain_name("localhost")
        .trust_anchors(roots.roots);
    let endpoint = Endpoint::from_shared(format!("https://127.0.0.1:{}", contact.port))
        .map_err(|_| "invalid worker address")?
        .tls_config(tls)
        .map_err(|_| "worker TLS configuration failed")?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT);
    let channel = timeout(RPC_TIMEOUT, endpoint.connect())
        .await
        .map_err(|_| "worker connection timed out")?
        .map_err(|_| "worker connection failed")?;
    Ok(WorkerClient::new(channel)
        .max_decoding_message_size(MESSAGE_LIMIT)
        .max_encoding_message_size(MESSAGE_LIMIT))
}

impl LaunchKey {
    pub(super) fn authorize<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        request.metadata_mut().insert(AUTH, self.0.clone());
        request
    }
}

/// One controller owns the command sequence. Never retry an ambiguous RPC.
pub struct Controller {
    client: WorkerClient<Channel>,
    key: LaunchKey,
    sequence: u64,
    lease: Duration,
    worker: EngineBuildInfo,
}

impl Controller {
    pub async fn open(
        contact: &Contact,
        key: LaunchKey,
        entry: &EngineBuildInfo,
    ) -> Result<Self, &'static str> {
        let request = key.authorize(OpenRequest {
            protocol: PROTOCOL,
            entry_build_json: encode(entry)?,
        });
        let mut client = connect(contact).await?;
        let reply = timeout(RPC_TIMEOUT, client.open(request))
            .await
            .map_err(|_| "worker handshake timed out")?
            .map_err(|_| "worker handshake failed")?
            .into_inner();
        let worker = check_peer(entry, reply.protocol, &reply.worker_build_json)?;
        let lease = Duration::from_millis(reply.lease_millis);
        if !valid_lease(lease) {
            return Err("invalid worker lease");
        }
        Ok(Self {
            client,
            key,
            sequence: 0,
            lease,
            worker,
        })
    }

    pub fn build(&self) -> &EngineBuildInfo {
        &self.worker
    }

    pub fn lease(&self) -> Duration {
        self.lease
    }

    pub async fn heartbeat(&mut self) -> Result<(), &'static str> {
        self.command(false).await
    }

    /// Acknowledges the stop request. The launcher must also check process exit.
    pub async fn cancel(mut self) -> Result<(), &'static str> {
        self.command(true).await
    }

    async fn command(&mut self, cancel: bool) -> Result<(), &'static str> {
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or("worker session closed")?;
        // If this future is dropped during I/O, do not reuse the sequence.
        self.sequence = u64::MAX;
        let request = self.key.authorize(Command { sequence });
        let response = timeout(self.lease.min(RPC_TIMEOUT), async {
            if cancel {
                self.client.cancel(request).await
            } else {
                self.client.heartbeat(request).await
            }
        })
        .await
        .map_err(|_| "worker command timed out")?
        .map_err(|_| "worker command failed")?;
        if response.into_inner().sequence != sequence {
            return Err("wrong worker acknowledgement");
        }
        self.sequence = sequence;
        Ok(())
    }
}
