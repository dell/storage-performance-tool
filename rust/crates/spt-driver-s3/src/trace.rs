//! What the trace of a step says about the requests of a client. Few steps
//! have one, and only their clients do any of this.
use crate::{
    Client, ClientConfig, RequestError,
    special::{Named, Special},
};
use spt_core::{
    OpType,
    trace::{Row, Status, Trace},
};
use spt_http::{Fault, Response, Visitor};
use std::{net::Ipv4Addr, sync::Arc, time::Instant};

/// For the clients of one load.
#[derive(Clone)]
pub(super) struct Tracing {
    trace: Arc<Trace>,
    /// Of the load. None if it mixes several ones.
    op: Option<OpType>,
    /// The names of its objects have their versions.
    versions: bool,
}

/// A request, from before it is sent until somebody writes it down. That is not
/// at its end, as the caller can still find out that the answer is no good.
pub(super) struct Tracer {
    config: Tracing,
    node: String,
    path: String,
    /// If the load works with them, the one that the request or its answer names.
    version: String,
    op: OpType,
    /// None as long as nobody knows, and if nobody is waiting for it any more.
    status: Option<Status>,
    started: Option<Instant>,
    duration: Option<u64>,
    latency: u64,
    data_latency: u64,
    /// What the request has to send, which counts also if it fails.
    pub body: u64,
    size: u64,
    place: Place,
}

/// Where the connection leads to.
#[derive(Clone, Copy)]
pub(super) enum Place {
    /// To the endpoint that the client has chosen.
    Named,
    /// To one of its addresses.
    At(Ipv4Addr),
    /// Nobody knows, as there was no answer about the next endpoint.
    Nowhere,
}

impl Tracer {
    fn new(config: &Tracing) -> Self {
        Self {
            config: config.clone(),
            node: String::new(),
            path: String::new(),
            version: String::new(),
            op: OpType::Noop,
            status: None,
            started: None,
            duration: None,
            latency: 0,
            data_latency: 0,
            body: 0,
            size: 0,
            place: Place::Named,
        }
    }

    fn begin(&mut self, op: OpType, path: &str, version: &str, body: usize) {
        self.write();
        self.op = self.config.op.unwrap_or(op);
        self.path.clear();
        self.path.push_str(path);
        self.version.clear();
        if self.config.versions {
            self.version.push_str(version);
        }
        (self.started, self.duration) = (None, None);
        (self.latency, self.data_latency) = (0, 0);
        self.body = body as u64;
    }

    /// If it has ended.
    fn write(&mut self) {
        let Some(status) = self.status.take() else {
            return;
        };
        if !self.version.is_empty() {
            self.path.push('~');
            self.path.push_str(&self.version);
        }
        self.config.trace.write(Row {
            node: &self.node,
            path: &self.path,
            op: self.op,
            status,
            start: self.started,
            duration: self.duration,
            latency: self.latency,
            data_latency: self.data_latency,
            size: (self.op != OpType::List).then_some(self.size),
        });
    }

    pub fn lead_to(&mut self, place: Place) {
        self.place = place;
    }

    /// The request is on its way.
    pub fn start(&mut self) {
        self.started = Some(Instant::now());
    }

    /// Its answer has these headers.
    pub fn name(&mut self, named: Named) {
        if self.config.versions && self.version.is_empty() {
            self.version = named.version().unwrap_or_default();
        }
    }

    /// Nobody waits for it any more.
    pub fn stop(&mut self, response: Option<&Response>, seen: Seen) {
        let Some(started) = self.started else {
            return;
        };
        let since = |moment: Instant| (moment - started).as_micros() as u64;
        self.duration = Some(since(Instant::now()).max(1));
        // Both count from the end of the request.
        let sending = match response {
            Some(response) => {
                self.latency = response.latency_us;
                response.ttfb_us.saturating_sub(response.latency_us)
            }
            None => {
                let sending = seen.sent.map_or(0, since);
                let latency = |answer| since(answer).saturating_sub(sending).max(1);
                self.latency = seen.answer.map_or(0, latency);
                sending
            }
        };
        let data = seen.data.filter(|_| self.op == OpType::Read);
        self.data_latency = data.map_or(0, |first| since(first).saturating_sub(sending));
    }
}

impl Drop for Tracer {
    fn drop(&mut self) {
        self.write();
    }
}

/// When a request was out, its answer began, and the payload of a good one did.
#[derive(Clone, Copy, Default)]
pub(super) struct Seen {
    /// Only if somebody tells.
    sent: Option<Instant>,
    answer: Option<Instant>,
    data: Option<Instant>,
}

pub(super) struct Watch<'a, V: ?Sized> {
    visit: &'a mut V,
    good: bool,
    pub seen: Seen,
    pub named: Named,
}

impl<'a, V: ?Sized> Watch<'a, V> {
    pub fn new(visit: &'a mut V) -> Self {
        Self {
            visit,
            good: false,
            seen: Seen::default(),
            named: Named::default(),
        }
    }
}

impl<V: Visitor + ?Sized> Visitor for Watch<'_, V> {
    fn answered(&mut self, sent: Instant, came: Instant) {
        (self.seen.sent, self.seen.answer) = (Some(sent), Some(came));
        self.visit.answered(sent, came);
    }

    fn status(&mut self, status: u16) {
        self.good = (200..300).contains(&status);
        self.seen.answer.get_or_insert_with(Instant::now);
        self.visit.status(status);
    }

    fn header(&mut self, name: &str, value: &[u8]) {
        self.named.header(name, value);
        self.visit.header(name, value);
    }

    fn body(&mut self, part: &[u8]) {
        // The first part can be empty.
        if self.good && !part.is_empty() {
            self.seen.data.get_or_insert_with(Instant::now);
        }
        self.visit.body(part);
    }

    fn refuses(&self) -> bool {
        self.visit.refuses()
    }
}

/// As v5 names what went wrong.
pub fn status_of(reason: RequestError, by_sdk: bool) -> Status {
    use RequestError::*;
    match reason {
        // For AWS, only a server can be at fault beyond 499.
        Http(413 | 414) if by_sdk => Status::Client,
        Http(504) if by_sdk => Status::Service,
        Http(status) => match Status::of(status) {
            // It is not the one that the operation needs.
            Status::Succeeded => Status::Client,
            other => other,
        },
        Transport | Unsent | RdmaTimeout | RdmaPreparation => Status::Io,
        Checksum | Differs(_) | RdmaProtocol => Status::Corrupt,
        NoUpload | NoETag => Status::NotFound,
        Refused { passes: true } | NotCopied { passes: true } | RdmaDeclined => Status::Service,
        Expression(_) => Status::Unknown,
        WrongVersion
        | Unnamed
        | OtherVersion
        | WrongSize
        | Listing(_)
        | Range(_)
        | NoRange(_)
        | Delete(_)
        | Refused { passes: false }
        | NotCopied { passes: false }
        | OntoItself => Status::Client,
    }
}

impl ClientConfig {
    /// Have each request about an object leave a row in `trace`, for a load of
    /// this type, or for one that mixes them. It names their `versions` if the
    /// item lists of the load do.
    pub fn traced(mut self, trace: Arc<Trace>, op: Option<OpType>, versions: bool) -> Self {
        self.tracing = Some(Tracing {
            trace,
            op,
            versions,
        });
        // Its requests are no plain ones any more.
        self.special
            .get_or_insert_with(|| Arc::new(Special::default()));
        self
    }

    pub(super) fn tracer(&self) -> Option<Box<Tracer>> {
        self.tracing.as_ref().map(|t| Box::new(Tracer::new(t)))
    }
}

impl Client {
    /// Whether the requests can be for other versions of the objects than the
    /// latest ones, or are not for the objects themselves, as far as the step
    /// says.
    #[inline]
    pub fn names_versions(&self) -> bool {
        let special = self.config.special.as_ref();
        self.sender.is_some() || special.is_some_and(|s| s.versions || s.tags.is_some())
    }

    /// Like [Self::prepare_path], for a request about an object, which leaves
    /// a row in the trace of the step if that has one.
    pub(super) fn prepare_object(
        &mut self,
        method: &str,
        path: &str,
        version: &str,
        body: &[u8],
    ) -> Result<(), RequestError> {
        if let Some(tracer) = &mut self.tracer {
            tracer.begin(operation(method), path, version, body.len());
        }
        match self.prepare_path(method, path, body) {
            Ok(false) => Ok(()),
            // It names the bucket, or nothing that can be requested.
            _ => Err(RequestError::Transport),
        }
    }

    /// The service copies an object of this size, which also counts if it fails.
    pub(super) fn expect_copy(&mut self, size: u64) {
        if let Some(tracer) = &mut self.tracer {
            tracer.body = size;
        }
    }

    /// Likewise for a page with the objects of a bucket.
    pub(super) fn prepare_page(&mut self, bucket: &str, prefix: &str) -> Result<(), RequestError> {
        if let Some(tracer) = &mut self.tracer {
            tracer.begin(OpType::List, prefix, "", 0);
        }
        // Like any request for a bucket itself.
        match self.prepare_path("HEAD", bucket, &[]) {
            Ok(true) => Ok(()),
            _ => Err(RequestError::Transport),
        }
    }

    /// Send the finished head, and this after it.
    pub(super) async fn converse(
        &mut self,
        body: &[u8],
        visit: &mut impl Visitor,
    ) -> Result<Response, Fault> {
        let head = self.head.as_bytes();
        let Some(tracer) = &mut self.tracer else {
            let sent = (self.connection).request_connected_visited(head, body, visit);
            let response = sent.await?;
            (self.latency_us, self.ttfb_us) = (response.latency_us, response.ttfb_us);
            return Ok(response);
        };
        let mut watch = Watch::new(visit);
        tracer.start();
        let sent = (self.connection).request_connected_visited(head, body, &mut watch);
        let result = sent.await;
        let (seen, named) = (watch.seen, watch.named);
        tracer.stop(result.as_ref().ok(), seen);
        tracer.name(named);
        if let Ok(response) = &result {
            (self.latency_us, self.ttfb_us) = (response.latency_us, response.ttfb_us);
        }
        result
    }

    /// Note how the request ended, and how many bytes it has moved. It may have
    /// never been sent.
    pub(super) fn traced<T>(
        &mut self,
        result: Result<T, RequestError>,
        bytes: impl FnOnce(&T) -> u64,
    ) -> Result<T, RequestError> {
        if self.tracer.is_some() {
            let (reason, size) = match &result {
                Ok(done) => (None, bytes(done)),
                Err(reason) => (Some(*reason), 0),
            };
            self.trace_end(reason, size);
        }
        result
    }

    #[cold]
    fn trace_end(&mut self, reason: Option<RequestError>, size: u64) {
        let by_sdk = self.sender.is_some();
        let Some(tracer) = &mut self.tracer else {
            return;
        };
        tracer.node.clear();
        if !by_sdk {
            let endpoint = &self.config.targets[self.place].endpoint;
            let one = self.config.targets.len() == 1;
            tracer.node = match tracer.place {
                Place::At(address) => format!("{address}:{}", endpoint.port()),
                Place::Nowhere if !one => String::new(),
                _ => endpoint.authority(),
            };
        }
        let status = reason.map(|reason| status_of(reason, by_sdk));
        tracer.status = Some(status.unwrap_or(Status::Succeeded));
        // As in v5, whose SDK only counts what it has stored.
        tracer.size = match reason {
            Some(_) if by_sdk || tracer.started.is_none() => 0,
            Some(_) => tracer.body,
            None => size,
        };
    }

    /// The caller found out that the last request has failed, whatever its
    /// answer said.
    pub fn refute(&mut self, reason: RequestError) {
        let ended = self.tracer.as_ref().is_some_and(|t| t.status.is_some());
        if ended {
            self.trace_end(Some(reason), 0);
        }
    }

    /// The caller did not wait any longer for the last request.
    pub fn abandoned(&mut self, reason: RequestError) {
        let Some(tracer) = &mut self.tracer else {
            return;
        };
        if tracer.status.is_none() {
            tracer.stop(None, Seen::default());
            self.trace_end(Some(reason), 0);
        }
    }

    /// An operation on this object has failed without any request.
    pub fn unsent(&mut self, op: OpType, path: &str, version: &str, reason: RequestError) {
        if let Some(tracer) = &mut self.tracer {
            tracer.begin(op, path, version, 0);
            // Nobody looked for an endpoint if SPT itself does not send it.
            let refused = matches!(reason, RequestError::NoRange(_) | RequestError::OntoItself);
            let before = refused.then(|| std::mem::replace(&mut tracer.place, Place::Nowhere));
            self.trace_end(Some(reason), 0);
            if let Some((tracer, place)) = self.tracer.as_mut().zip(before) {
                tracer.lead_to(place);
            }
        }
    }
}

/// What a method does to an object, as far as that is all that it does.
fn operation(method: &str) -> OpType {
    match method {
        "GET" => OpType::Read,
        "HEAD" => OpType::Stat,
        "DELETE" => OpType::Delete,
        _ => OpType::Create,
    }
}
