use std::{
    io,
    pin::pin,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use hyper_util::rt::TokioIo;
use rustls::{RootCertStore, pki_types::CertificateDer};
use spt_build_info::EngineBuildInfo;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::{timeout, timeout_at},
};
use tonic::{
    Request,
    transport::{Channel, ClientTlsConfig, Endpoint},
};

use super::clock::Zero;
use super::wire::{Command, OpenRequest, worker_client::WorkerClient};
use super::{
    AUTH, Contact, LaunchKey, MESSAGE_LIMIT, PROTOCOL, RPC_TIMEOUT, check_peer, encode, valid_lease,
};

fn endpoint(contact: &Contact) -> Result<Endpoint, &'static str> {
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
        .connect_timeout(RPC_TIMEOUT);
    Ok(endpoint)
}

/// Wait for an answer as long as this `limit`. If this process has stood still
/// in the meantime, the answer can be there without anybody having seen it.
async fn answer<T>(limit: Duration, call: impl Future<Output = T>) -> Option<T> {
    /// A timer is never that late otherwise.
    const STILL: Duration = Duration::from_millis(500);
    /// How often that can happen to one call.
    const TIMES: usize = 4;
    let mut call = pin!(call);
    for _ in 0..TIMES {
        let end = tokio::time::Instant::now() + limit;
        if let Ok(answer) = timeout_at(end, &mut call).await {
            return Some(answer);
        }
        if end.elapsed() < STILL {
            break;
        }
    }
    None
}

pub(super) async fn connect(contact: &Contact) -> Result<WorkerClient<Channel>, &'static str> {
    client(endpoint(contact)?.connect()).await
}

async fn client(
    future: impl Future<Output = Result<Channel, tonic::transport::Error>>,
) -> Result<WorkerClient<Channel>, &'static str> {
    let channel = timeout(RPC_TIMEOUT, future)
        .await
        .map_err(|_| "worker connection timed out")?
        .map_err(|_| "worker connection failed")?;
    Ok(WorkerClient::new(channel)
        .max_decoding_message_size(super::REPLY_LIMIT)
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
    corrupt: u64,
    zero: Option<Zero>,
}

static CORRUPT: AtomicU64 = AtomicU64::new(0);

/// Corrupt objects that all workers of this process have reported.
pub fn corrupt() -> u64 {
    CORRUPT.load(Ordering::Relaxed)
}

impl Controller {
    pub async fn open(
        contact: &Contact,
        key: LaunchKey,
        entry: &EngineBuildInfo,
    ) -> Result<Self, &'static str> {
        let request = encode(entry)?;
        Self::admit(connect(contact).await?, key, entry, request).await
    }

    /// Authenticate over a single preconnected transport (for example ssh -W).
    /// Never reconnect via a TCP fallback or reuse the launch credential.
    pub async fn open_over(
        contact: &Contact,
        key: LaunchKey,
        entry: &EngineBuildInfo,
        stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
    ) -> Result<Self, &'static str> {
        let request = encode(entry)?;
        let mut stream = Some(TokioIo::new(stream));
        let connector = tower::service_fn(move |_| {
            std::future::ready(
                stream
                    .take()
                    .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected)),
            )
        });
        let channel = client(endpoint(contact)?.connect_with_connector(connector)).await?;
        Self::admit(channel, key, entry, request).await
    }

    async fn admit(
        mut client: WorkerClient<Channel>,
        key: LaunchKey,
        entry: &EngineBuildInfo,
        entry_build_json: Vec<u8>,
    ) -> Result<Self, &'static str> {
        let request = key.authorize(OpenRequest {
            protocol: PROTOCOL,
            entry_build_json,
        });
        let reply = answer(RPC_TIMEOUT, client.open(request))
            .await
            .ok_or("worker handshake timed out")?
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
            corrupt: 0,
            zero: None,
        })
    }

    pub fn build(&self) -> &EngineBuildInfo {
        &self.worker
    }

    pub fn lease(&self) -> Duration {
        self.lease
    }

    /// When the clock of the worker was at zero, by that of this process. Only
    /// a worker that has not answered a step yet has none.
    pub fn zero(&self) -> Option<Instant> {
        self.zero.map(|zero| zero.at)
    }

    pub async fn heartbeat(&mut self) -> Result<(), &'static str> {
        self.command(false).await
    }

    /// Acknowledges the stop request. The launcher must also check process exit.
    pub async fn cancel(mut self) -> Result<(), &'static str> {
        self.command(true).await
    }

    fn reserve(&mut self) -> Result<u64, &'static str> {
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or("worker session closed")?;
        // If this future is dropped during I/O, do not reuse the sequence.
        self.sequence = u64::MAX;
        Ok(sequence)
    }

    async fn command(&mut self, cancel: bool) -> Result<(), &'static str> {
        let sequence = self.reserve()?;
        let request = self.key.authorize(Command { sequence });
        let response = answer(self.lease.min(RPC_TIMEOUT), async {
            if cancel {
                self.client.cancel(request).await
            } else {
                self.client.heartbeat(request).await
            }
        })
        .await
        .ok_or("worker command timed out")?
        .map_err(|_| "worker command failed")?;
        if response.into_inner().sequence != sequence {
            return Err("wrong worker acknowledgement");
        }
        self.sequence = sequence;
        Ok(())
    }
}

impl Controller {
    /// Reject unencodable requests before staging any workers.
    pub fn check_inspection(input: &super::InspectNics) -> Result<(), &'static str> {
        use prost::Message;
        // Reserve room for the sequence, ordinal and action framing.
        if input.encoded_len() > super::MESSAGE_LIMIT - 32 {
            return Err("worker NIC request too large");
        }
        Ok(())
    }

    /// Inspect a fresh worker once. Only heartbeat and cancel remain valid.
    pub async fn inspect_nics(
        &mut self,
        input: super::InspectNics,
    ) -> Result<Vec<u8>, &'static str> {
        Self::check_inspection(&input)?;
        let reply = self
            .exchange(1, super::wire::step_request::Action::InspectNics(input))
            .await?;
        self.sequence = reply.sequence;
        Ok(reply.nic_report)
    }

    pub(super) async fn step(
        &mut self,
        step: u64,
        action: super::wire::step_request::Action,
    ) -> Result<super::Phase, &'static str> {
        let reply = self.exchange(step, action).await?;
        if reply.part.is_some() {
            return Err("unexpected worker artifact");
        }
        self.sequence = reply.sequence;
        Ok(reply.phase())
    }

    pub(super) async fn exchange(
        &mut self,
        step: u64,
        action: super::wire::step_request::Action,
    ) -> Result<super::wire::StepReply, &'static str> {
        let sequence = self.reserve()?;
        let inspect = matches!(action, super::wire::step_request::Action::InspectNics(_));
        let poll = matches!(action, super::wire::step_request::Action::Poll(_));
        let request = self.key.authorize(super::wire::StepRequest {
            sequence,
            step,
            action: Some(action),
        });
        let asked = Instant::now();
        let reply = answer(self.lease.min(RPC_TIMEOUT), self.client.step(request))
            .await
            .ok_or("worker step timed out")?
            .map_err(|_| "worker step command failed")?
            .into_inner();
        let zero = Zero::of(reply.clock, asked, Instant::now());
        let zero = zero.ok_or("impossible worker clock")?;
        self.zero = Some(self.zero.map_or(zero, |last| last.or(zero)));
        let phase = reply.phase();
        if inspect != (phase == super::Phase::Inspected)
            || inspect == reply.nic_report.is_empty()
            || reply.nic_report.len() > super::NIC_REPORT_LIMIT
            || inspect && reply.part.is_some()
        {
            return Err("unexpected worker NIC report");
        }
        if !reply.progress.is_empty()
            && (!poll
                || reply.progress.len() as u64 > spt_core::WORKER_STATISTICS_LIMIT
                || !matches!(
                    phase,
                    super::Phase::Running | super::Phase::Succeeded | super::Phase::Failed
                ))
        {
            return Err("unexpected worker progress");
        }
        if reply.details.len() > super::DETAILS_LIMIT || !reply.details.is_empty() && !poll {
            return Err("unexpected worker details");
        }
        if reply.setup.len() > super::SETUP_LIMIT
            || !reply.setup.is_empty()
                && !(poll && matches!(phase, super::Phase::Prepared | super::Phase::Failed))
        {
            return Err("unexpected worker setup report");
        }
        if reply.missing > 0 && phase != super::Phase::Prepared {
            return Err("unexpected worker validation");
        }
        if reply.sequence != sequence || reply.step != step || phase == super::Phase::Unspecified {
            return Err("wrong worker step acknowledgement");
        }
        let found = reply.corrupt.checked_sub(self.corrupt);
        CORRUPT.fetch_add(
            found.ok_or("inconsistent worker corruption count")?,
            Ordering::Relaxed,
        );
        self.corrupt = reply.corrupt;
        // Keep the reservation poisoned through validation and local artifact
        // I/O. Only the caller knows when it is safe to advance again.
        Ok(reply)
    }

    pub(super) fn accept_part(&mut self, sequence: u64) {
        self.sequence = sequence;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use tokio::{sync::oneshot, task};

    #[tokio::test]
    async fn an_answer_is_seen_after_a_standstill() {
        let limit = Duration::from_millis(50);
        for (still, expected) in [(900, Some(Ok(1))), (0, None)] {
            let (tell, told) = oneshot::channel();
            let worker = task::spawn(async move {
                // Nothing of this process goes on.
                thread::sleep(Duration::from_millis(still));
                task::yield_now().await;
                if still == 0 {
                    tokio::time::sleep(3 * limit).await;
                }
                let _ = tell.send(1);
            });
            let found = answer(limit, told).await;
            assert_eq!(found, expected, "{still}");
            worker.await.unwrap();
        }
    }
}
