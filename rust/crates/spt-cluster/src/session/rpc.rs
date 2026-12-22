use std::{sync::Arc, time::Duration};

use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use spt_build_info::EngineBuildInfo;
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout_at},
};
use tokio_rustls::TlsAcceptor;
use tonic::{Request, Response, Status, service::interceptor::InterceptedService};

use super::wire::{
    Ack, Command, OpenRequest, StepReply, StepRequest, Welcome,
    worker_server::{Worker, WorkerServer},
};
use super::{AUTH, LaunchKey, MESSAGE_LIMIT, check_peer};

pub(super) enum Action {
    Open,
    Heartbeat(u64),
    Cancel(u64),
    Step(super::steps::Call),
}

pub(super) type Event = (Action, oneshot::Sender<Result<(), Status>>);

pub(super) struct Service {
    pub key: LaunchKey,
    pub build: EngineBuildInfo,
    pub welcome: Welcome,
    pub events: mpsc::Sender<Event>,
}

impl Service {
    async fn submit(&self, action: Action) -> Result<(), Status> {
        let (tx, rx) = oneshot::channel();
        self.events
            .try_send((action, tx))
            .map_err(|_| Status::unavailable("worker unavailable"))?;
        rx.await
            .map_err(|_| Status::unavailable("worker stopped"))?
    }

    fn authenticate(&self, request: Request<()>) -> Result<Request<()>, Status> {
        let mut values = request.metadata().get_all(AUTH).iter();
        if let Some(value) = values.next()
            && values.next().is_none()
            && bool::from(value.as_bytes().ct_eq(self.key.0.as_bytes()))
        {
            return Ok(request);
        }
        Err(Status::unauthenticated("worker authentication required"))
    }

    pub async fn serve(
        self: Arc<Self>,
        socket: TcpStream,
        tls: TlsAcceptor,
        mut closed: watch::Receiver<bool>,
    ) {
        // TLS and the first authenticated request share one short budget.
        // Completing TLS or sending HTTP/2 pings cannot hold a slot open.
        let lease = Duration::from_millis(self.welcome.lease_millis);
        let first = Instant::now() + Duration::from_secs(1).min(lease / 2);
        let stream = tokio::select! {
            _ = closed.wait_for(|stop| *stop) => return,
            result = timeout_at(first, tls.accept(socket)) => match result {
                Ok(Ok(stream)) if stream.get_ref().1.alpn_protocol() == Some(b"h2") => stream,
                _ => return,
            },
        };
        let worker = WorkerServer::from_arc(self.clone())
            .max_decoding_message_size(MESSAGE_LIMIT)
            .max_encoding_message_size(super::REPLY_LIMIT);
        // This timer only reclaims idle connections. The supervisor alone
        // decides whether a command is fresh enough to renew the session.
        let (activity, mut idle) = watch::channel(first);
        let service = InterceptedService::new(worker, move |req| {
            let authenticated = self.authenticate(req)?;
            activity.send_replace(Instant::now() + lease);
            Ok(authenticated)
        });
        let conn = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .max_concurrent_streams(8)
            .max_header_list_size(8192)
            .serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
        tokio::pin!(conn);
        loop {
            let deadline = *idle.borrow_and_update();
            tokio::select! {
                biased;
                _ = closed.wait_for(|stop| *stop) => break,
                result = idle.changed() => if result.is_err() { return; },
                _ = sleep_until(deadline) => return,
                _ = &mut conn => return,
            }
        }
        conn.as_mut().graceful_shutdown();
        let _ = conn.await;
    }
}

#[tonic::async_trait]
impl Worker for Service {
    async fn open(&self, req: Request<OpenRequest>) -> Result<Response<Welcome>, Status> {
        let req = req.into_inner();
        check_peer(&self.build, req.protocol, &req.entry_build_json)
            .map_err(Status::failed_precondition)?;
        self.submit(Action::Open).await?;
        Ok(Response::new(self.welcome.clone()))
    }

    async fn heartbeat(&self, req: Request<Command>) -> Result<Response<Ack>, Status> {
        let sequence = req.into_inner().sequence;
        self.submit(Action::Heartbeat(sequence)).await?;
        Ok(Response::new(Ack { sequence }))
    }

    async fn step(&self, req: Request<StepRequest>) -> Result<Response<StepReply>, Status> {
        let (reply, response) = oneshot::channel();
        self.submit(Action::Step((req.into_inner(), reply))).await?;
        response
            .await
            .map_err(|_| Status::unavailable("worker step stopped"))?
            .map(Response::new)
    }

    async fn cancel(&self, req: Request<Command>) -> Result<Response<Ack>, Status> {
        let sequence = req.into_inner().sequence;
        self.submit(Action::Cancel(sequence)).await?;
        Ok(Response::new(Ack { sequence }))
    }
}
