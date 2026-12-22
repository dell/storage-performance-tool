use std::{
    io,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use rustls::pki_types::PrivatePkcs8KeyDer;
use spt_build_info::EngineBuildInfo;
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    net::TcpListener,
    sync::{mpsc, watch},
    task::JoinSet,
    time::{Instant, sleep_until, timeout},
};
use tokio_rustls::TlsAcceptor;
use tonic::Status;

use super::rpc::{Action, Service};
use super::wire::Welcome;
use super::{Contact, LaunchKey, PROTOCOL, RPC_TIMEOUT, encode, valid_lease};

pub(super) const MAX_CONNECTIONS: usize = 16;
const CLOSE_TIMEOUT: Duration = Duration::from_millis(300);

// A reset in the listener backlog is independent of an established
// session. Back off even on resource exhaustion, while the outer select
// continues to service the pipe, commands and both watchdogs.
async fn accept_next<T, F: Future<Output = io::Result<T>>>(mut accept: impl FnMut() -> F) -> T {
    loop {
        match accept().await {
            Ok(connection) => return connection,
            Err(error) => {
                let delay = match error.kind() {
                    io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::Interrupted => 1,
                    _ => 100,
                };
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Stop {
    Cancelled,
    PipeClosed,
    LeaseExpired,
    OpenTimeout,
}

/// Dropping the supervisor must also signal any independently running step.
struct Cancellation(Arc<AtomicBool>);

impl Drop for Cancellation {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub struct Worker<P> {
    pipe: P,
    listener: TcpListener,
    tls: TlsAcceptor,
    key: LaunchKey,
    build: EngineBuildInfo,
    welcome: Welcome,
    lease: Duration,
    open_deadline: Instant,
}

impl<P: AsyncRead + Unpin> Worker<P> {
    /// Read exactly one launch key. The rest of the pipe is a lifetime signal.
    pub async fn bind(
        mut pipe: P,
        build: EngineBuildInfo,
        lease: Duration,
    ) -> Result<(Self, Contact), &'static str> {
        if !valid_lease(lease) {
            return Err("invalid worker lease");
        }
        let welcome = Welcome {
            protocol: PROTOCOL,
            worker_build_json: encode(&build)?,
            lease_millis: lease.as_millis() as u64,
        };
        let mut bytes = [0; 32];
        timeout(RPC_TIMEOUT, pipe.read_exact(&mut bytes))
            .await
            .map_err(|_| "worker key read timed out")?
            .map_err(|_| "worker key read failed")?;
        if bytes == [0; 32] {
            return Err("invalid launch key");
        }

        let pair = rcgen::generate_simple_self_signed(vec!["localhost".into()])
            .map_err(|_| "worker certificate generation failed")?;
        let key = PrivatePkcs8KeyDer::from(pair.signing_key.serialize_der());
        let mut config = rustls::ServerConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| "worker TLS unavailable")?
        .with_no_client_auth()
        .with_single_cert(vec![pair.cert.der().clone()], key.into())
        .map_err(|_| "worker TLS configuration failed")?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .map_err(|_| "worker bind failed")?;
        let contact = Contact {
            port: listener
                .local_addr()
                .map_err(|_| "worker address unavailable")?
                .port(),
            certificate_der: pair.cert.der().to_vec(),
        };
        let worker = Self {
            pipe,
            listener,
            tls: TlsAcceptor::from(Arc::new(config)),
            key: LaunchKey::from_bytes(&bytes),
            build,
            welcome,
            lease,
            open_deadline: Instant::now() + RPC_TIMEOUT,
        };
        Ok((worker, contact))
    }

    /// Run one session callback after admission. It must yield and return on
    /// cancellation. Run synchronous engine work outside the control runtime.
    pub async fn serve<F, Fut>(self, drain: Duration, on_open: F) -> Result<Stop, &'static str>
    where
        F: FnOnce(Arc<AtomicBool>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.supervise(drain, false, std::future::pending(), move |stop, _| {
            on_open(stop)
        })
        .await
    }

    /// Only a worker with a step handler may accept work. Never await the
    /// handler inside the supervisor, even during slow inventory transfers.
    /// The handler must retain Steps until shutdown. A prepared engine may
    /// extend the base drain deadline to cover its operation wait.
    pub async fn serve_with_steps<F, Fut>(
        self,
        drain: Duration,
        on_open: F,
    ) -> Result<Stop, &'static str>
    where
        F: FnOnce(Arc<AtomicBool>, super::Steps) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.serve_until(drain, std::future::pending(), on_open)
            .await
    }

    /// A process signal must use the same drain path as pipe and lease loss.
    pub async fn serve_until<F, Fut>(
        self,
        drain: Duration,
        interrupt: impl Future<Output = ()>,
        on_open: F,
    ) -> Result<Stop, &'static str>
    where
        F: FnOnce(Arc<AtomicBool>, super::Steps) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.supervise(drain, true, interrupt, on_open).await
    }

    async fn supervise<F, Fut>(
        mut self,
        drain: Duration,
        accepts_steps: bool,
        interrupt: impl Future<Output = ()>,
        on_open: F,
    ) -> Result<Stop, &'static str>
    where
        F: FnOnce(Arc<AtomicBool>, super::Steps) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        tokio::pin!(interrupt);
        if drain > Duration::from_secs(86400) {
            return Err("invalid worker drain");
        }
        let (events, mut rx) = mpsc::channel(MAX_CONNECTIONS);
        let service = Arc::new(Service {
            key: self.key,
            build: self.build,
            welcome: self.welcome,
            events,
        });
        let (shutdown, closed) = watch::channel(false);
        let mut connections = JoinSet::new();
        let mut runner = JoinSet::new();
        let cancel = Cancellation(Arc::new(AtomicBool::new(false)));
        let (steps, requests) = mpsc::channel(1);
        let step_drain = Arc::new(AtomicU64::new(0));
        let mut callback = Some((on_open, requests));
        let mut sequence = 0_u64;
        let mut deadline = self.open_deadline;
        let mut byte = [0];
        // Only this loop can admit a session or move the deadline. Give
        // the watchdogs priority even when the command queue is full.
        let result = loop {
            let expired = if callback.is_some() {
                Stop::OpenTimeout
            } else {
                Stop::LeaseExpired
            };
            tokio::select! {
                biased;
                _ = &mut interrupt => break Err("worker interrupted"),
                _ = sleep_until(deadline) => break Ok(expired),
                read = self.pipe.read(&mut byte) => {
                    if read.is_err_and(|error| error.kind() == io::ErrorKind::Interrupted) {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    break Ok(Stop::PipeClosed);
                }
                Some(_) = runner.join_next() => break Err("worker callback exited before cancellation"),
                _ = steps.closed(), if accepts_steps => break Err("worker step handler stopped"),
                Some((action, reply)) = rx.recv() => {
                    let now = Instant::now();
                    if now >= deadline {
                        break Ok(expired);
                    }
                    if reply.is_closed() {
                        continue;
                    }
                    match action {
                        Action::Open if callback.is_some() => {
                            let (start, requests) = callback.take().unwrap();
                            let flag = cancel.0.clone();
                            let handler = super::Steps::new(requests, flag.clone(), step_drain.clone());
                            runner.spawn(async move { start(flag, handler).await });
                            deadline = now + self.lease;
                        }
                        Action::Step(call) if callback.is_none()
                            && sequence.checked_add(1) == Some(call.0.sequence) => {
                            let n = call.0.sequence;
                            if !accepts_steps || steps.try_send(call).is_err() {
                                let _ = reply.send(Err(Status::unavailable("worker step unavailable")));
                                continue;
                            }
                            sequence = n;
                            deadline = now + self.lease;
                        }
                        Action::Heartbeat(n) | Action::Cancel(n)
                            if callback.is_none() && sequence.checked_add(1) == Some(n) => {
                            if matches!(action, Action::Cancel(_)) {
                                let _ = reply.send(Ok(()));
                                break Ok(Stop::Cancelled);
                            }
                            sequence = n;
                            deadline = now + self.lease;
                        }
                        _ => {
                            let _ = reply.send(Err(Status::failed_precondition("unexpected worker command")));
                            continue;
                        }
                    }
                    let _ = reply.send(Ok(()));
                }
                Some(_) = connections.join_next() => (),
                (socket, _) = accept_next(|| self.listener.accept()), if connections.len() < MAX_CONNECTIONS => {
                    connections.spawn(service.clone().serve(socket, self.tls.clone(), closed.clone()));
                }
            }
        };
        drop(rx);
        drop(self.listener);
        drop(cancel);
        drop(steps);
        let drain = drain.max(Duration::from_secs(step_drain.load(Ordering::Acquire)));
        shutdown.send_replace(true);
        // Give the Cancel reply a chance to flush, without letting a stalled
        // stream extend the runner's drain deadline.
        let (_, drained) = tokio::join!(
            async {
                let _ = timeout(CLOSE_TIMEOUT, async {
                    while connections.join_next().await.is_some() {}
                })
                .await;
                connections.shutdown().await;
            },
            async {
                let result = timeout(drain, runner.join_next()).await;
                if result.is_err() {
                    runner.abort_all();
                }
                result
            },
        );
        match drained {
            Err(_) => Err("worker drain timed out"),
            Ok(Some(Err(_))) => Err("worker callback failed"),
            _ => result,
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn accepting_a_new_peer_recovers_from_transient_errors() {
    use io::ErrorKind::{ConnectionAborted, ConnectionReset, Interrupted, Other};
    let mut attempts = [ConnectionAborted, ConnectionReset, Interrupted, Other].into_iter();
    let socket = accept_next(|| {
        std::future::ready(match attempts.next() {
            Some(kind) => Err(kind.into()),
            None => Ok(42),
        })
    })
    .await;
    assert_eq!(socket, 42);
}
