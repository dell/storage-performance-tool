//! The HTTP client of the SDK, and what its requests and answers are like on
//! the way. The SDK repeats requests by itself and shows only what it has made
//! of the last answer.

use aws_smithy_http_client::tls::{Provider, rustls_provider::CryptoMode};
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        connection::CaptureSmithyConnection,
        http::{
            HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
            SharedHttpClient, SharedHttpConnector,
        },
        orchestrator::HttpRequest,
        result::ConnectorError,
        runtime_components::{RuntimeComponents, RuntimeComponentsBuilder},
    },
    http::Headers,
};
use aws_smithy_types::{body::SdkBody, config_bag::ConfigBag};
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use hyper_util::client::legacy;
use spt_driver_s3::RequestError;
use spt_http::Response;
use std::{
    error, fmt,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::time::{Instant, Sleep};

/// So much of a request goes to the connection at once. It takes more as soon
/// as it has room for that, which shows that the target still reads.
const PIECE: usize = 64 << 10;
/// How soon it shows that there is a connection.
const LOOK: Duration = Duration::from_millis(100);
const VERSION: &str = "x-amz-version-id";

/// What the log of the step says at its end, as the SDK keeps it for itself.
#[derive(Debug, Default)]
pub struct Counts {
    /// Requests that were sent again.
    pub repeated: AtomicU64,
    /// Attempts that moved nothing for too long.
    pub stalled: AtomicU64,
}

#[derive(Clone, Debug)]
pub struct Limits {
    /// How long an attempt may move nothing. Any time if None.
    pub stall: Option<Duration>,
    /// How long it may take to connect, when nothing moves either.
    pub connect: Duration,
}

/// A request and its last answer.
#[derive(Debug, Default)]
pub struct Exchange(Mutex<State>);

#[derive(Debug, Default)]
pub struct State {
    /// The first attempt.
    pub begun: Option<Instant>,
    /// The first time that somebody had taken all of the request.
    pub sent: Option<Instant>,
    /// The last answer, and its first byte.
    pub answered: Option<Instant>,
    pub status: u16,
    pub headers: Headers,
    /// Only if the exchange keeps it.
    pub body: Vec<u8>,
    /// The body had an end.
    pub whole: bool,
    /// Nobody else gets the body.
    always: bool,
    /// Nor that of this answer.
    keeps: bool,
    attempts: u64,
    /// The last attempt has no answer yet, or none with an end.
    open: bool,
    /// That of the last attempt, once it has one.
    connection: Option<CaptureSmithyConnection>,
    /// How many attempts before the last one ended like that.
    pub doubts: u64,
    /// What the target last said when it refused an attempt.
    refusal: Option<u16>,
}

impl State {
    /// The target may have done what the last attempt asks for, and nobody
    /// knows.
    pub fn doubt(&self) -> bool {
        let connection = self.connection.as_ref();
        self.open && connection.is_none_or(|connection| connection.get().is_some())
    }

    /// What a request has come to whose last attempt has no answer. If the
    /// target has refused all those that reached it, this is what it said.
    pub fn silence(&self) -> RequestError {
        if self.doubt() || self.doubts > 0 {
            return RequestError::Transport;
        }
        match self.refusal {
            Some(status) => RequestError::Http(status),
            None if self.status != 0 => RequestError::Transport,
            None => RequestError::Unsent,
        }
    }

    /// All of the answer is there.
    fn end(&mut self) {
        (self.whole, self.open) = (true, false);
    }

    /// The answer, whose payload had so many bytes.
    pub fn response(&self, bytes: u64) -> Response {
        let after = |start: Option<Instant>| {
            let time = self.answered.zip(start).map(|(end, start)| end - start);
            time.unwrap_or_default().as_micros().max(1) as u64
        };
        Response::of(self.status, bytes, after(self.sent), after(self.begun))
    }
}

impl Exchange {
    /// With the body of the answer if nobody else gets that.
    pub fn new(keeps: bool) -> Arc<Self> {
        let state = State {
            always: keeps,
            ..State::default()
        };
        Arc::new(Self(Mutex::new(state)))
    }

    pub fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }
}

/// When an attempt has last moved something.
#[derive(Debug, Default)]
struct Progress(Mutex<Option<Instant>>);

impl Progress {
    fn touch(&self) {
        *self.0.lock().unwrap() = Some(Instant::now());
    }

    fn last(&self) -> Option<Instant> {
        *self.0.lock().unwrap()
    }
}

/// An HTTP client for the requests of one thread, which shows each
/// [Exchange] to who has put it into the request.
pub fn client(secure: bool, limits: Limits, counts: Arc<Counts>) -> SharedHttpClient {
    let inner = aws_smithy_http_client::Builder::new();
    let inner = if secure {
        let provider = Provider::Rustls(CryptoMode::AwsLc);
        inner.tls_provider(provider).build_https()
    } else {
        // The first request of each thread need not wait for certificates.
        inner.build_http()
    };
    SharedHttpClient::new(Watching {
        inner,
        limits,
        counts,
    })
}

#[derive(Debug)]
struct Watching {
    inner: SharedHttpClient,
    limits: Limits,
    counts: Arc<Counts>,
}

impl HttpClient for Watching {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        SharedHttpConnector::new(Watched {
            inner: self.inner.http_connector(settings, components),
            limits: self.limits.clone(),
            counts: self.counts.clone(),
        })
    }

    /// Read the certificates of the system now, and not for the first request.
    fn validate_base_client_config(
        &self,
        components: &RuntimeComponentsBuilder,
        config: &ConfigBag,
    ) -> Result<(), BoxError> {
        self.inner.validate_base_client_config(components, config)
    }
}

#[derive(Debug)]
struct Watched {
    inner: SharedHttpConnector,
    limits: Limits,
    counts: Arc<Counts>,
}

#[derive(Debug)]
struct Stalled;

impl fmt::Display for Stalled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the connection moved no data for too long")
    }
}

impl error::Error for Stalled {}

impl HttpConnector for Watched {
    fn call(&self, mut request: HttpRequest) -> HttpConnectorFuture {
        let Some(exchange) = request.extension::<Arc<Exchange>>().cloned() else {
            return self.inner.call(request);
        };
        let progress = Arc::new(Progress::default());
        let begun = Instant::now();
        let connection = match request.extension::<CaptureSmithyConnection>() {
            Some(connection) => connection.clone(),
            None => {
                let connection = CaptureSmithyConnection::new();
                request.add_extension(connection.clone());
                connection
            }
        };
        {
            let mut state = exchange.state();
            state.begun.get_or_insert(begun);
            state.attempts += 1;
            if state.attempts > 1 {
                self.counts.repeated.fetch_add(1, Relaxed);
            }
            state.doubts += u64::from(state.doubt());
            state.open = true;
            state.connection = Some(connection.clone());
            (state.status, state.whole, state.keeps) = (0, false, state.always);
            state.headers = Headers::new();
            state.body.clear();
        }
        let body = request.take_body();
        *request.body_mut() = if body.is_end_stream() {
            exchange.state().sent.get_or_insert(begun);
            body
        } else {
            SdkBody::from_body_1_x(Pieces {
                body,
                left: Bytes::new(),
                progress: progress.clone(),
                exchange: exchange.clone(),
            })
        };
        let limits = self.limits.clone();
        let counts = self.counts.clone();
        let call = self.inner.call(request);
        HttpConnectorFuture::new(async move {
            let mut response = tokio::select! {
                biased;
                response = call => response.inspect_err(|error| {
                    exchange.state().open = !never_sent(error);
                })?,
                () = stall(&limits, &progress, &connection, begun) => {
                    counts.stalled.fetch_add(1, Relaxed);
                    return Err(ConnectorError::timeout(Stalled.into()));
                }
            };
            {
                let mut state = exchange.state();
                state.answered = Some(Instant::now());
                state.status = response.status().as_u16();
                state.headers = response.headers().clone();
                state.whole = response.body().is_end_stream();
                let refused = !(200..300).contains(&state.status);
                if refused {
                    state.refusal = Some(state.status);
                }
                state.keeps |= refused;
                state.open = !refused && !state.whole;
            }
            // The SDK takes no answer that says the same twice.
            let versions: Vec<_> = response.headers().get_all(VERSION).collect();
            if let [version, others @ ..] = &*versions
                && !others.is_empty()
                && others.iter().all(|other| other == version)
            {
                let version = version.to_string();
                response.headers_mut().insert(VERSION, version);
            }
            let most = limits.stall;
            Ok(response.map(|body| {
                SdkBody::from_body_1_x(Answer {
                    ended: body.is_end_stream(),
                    body,
                    alarm: most.map(|most| (Box::pin(tokio::time::sleep(most)), most)),
                    exchange: exchange.clone(),
                    counts: counts.clone(),
                })
            }))
        })
    }
}

/// Whether there was no connection for the request.
fn never_sent(reason: &ConnectorError) -> bool {
    let mut next = Some(reason as &dyn error::Error);
    while let Some(error) = next {
        if let Some(error) = error.downcast_ref::<legacy::Error>() {
            return error.is_connect();
        }
        next = error.source();
    }
    false
}

/// Ends if the attempt that has `begun` then moves nothing for too long.
async fn stall(
    limits: &Limits,
    progress: &Progress,
    connection: &CaptureSmithyConnection,
    begun: Instant,
) {
    let Some(most) = limits.stall else {
        return std::future::pending().await;
    };
    loop {
        // Not every request has content that could move.
        if progress.last().is_none() && connection.get().is_some() {
            progress.touch();
        }
        let now = Instant::now();
        let (late, look) = match progress.last() {
            Some(last) => (last + most, most),
            None => (begun + most.max(limits.connect), LOOK),
        };
        if late <= now {
            return;
        }
        tokio::time::sleep_until(late.min(now + look)).await;
    }
}

type Error = <SdkBody as Body>::Error;
type Piece = Poll<Option<Result<Frame<Bytes>, Error>>>;

/// The body of a request, which shows how much of it is on its way.
struct Pieces {
    body: SdkBody,
    left: Bytes,
    progress: Arc<Progress>,
    exchange: Arc<Exchange>,
}

impl Body for Pieces {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Piece {
        let this = &mut *self;
        if this.left.is_empty() {
            match ready!(Pin::new(&mut this.body).poll_frame(cx)) {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) => this.left = data,
                    Err(trailers) => return Poll::Ready(Some(Ok(trailers))),
                },
                end => return Poll::Ready(end),
            }
        }
        this.progress.touch();
        let piece = this.left.split_to(this.left.len().min(PIECE));
        if this.is_end_stream() {
            let mut state = this.exchange.state();
            state.sent.get_or_insert_with(Instant::now);
        }
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.left.is_empty() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let (body, left) = (Body::size_hint(&self.body), self.left.len() as u64);
        let mut hint = SizeHint::new();
        hint.set_lower(body.lower() + left);
        if let Some(upper) = body.upper() {
            hint.set_upper(upper + left);
        }
        hint
    }
}

/// The body of an answer, which fails if nothing more of it comes.
struct Answer {
    body: SdkBody,
    /// Somebody knows that there is no more. Who compares the content with its
    /// checksum keeps the last piece if they differ and it is known to be the
    /// last one. So it does not say that.
    ended: bool,
    alarm: Option<(Pin<Box<Sleep>>, Duration)>,
    exchange: Arc<Exchange>,
    counts: Arc<Counts>,
}

impl Body for Answer {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Piece {
        let this = &mut *self;
        let Poll::Ready(frame) = Pin::new(&mut this.body).poll_frame(cx) else {
            let Some((alarm, _)) = &mut this.alarm else {
                return Poll::Pending;
            };
            ready!(alarm.as_mut().poll(cx));
            this.counts.stalled.fetch_add(1, Relaxed);
            return Poll::Ready(Some(Err(Stalled.into())));
        };
        if let Some((alarm, most)) = &mut this.alarm {
            alarm.as_mut().reset(Instant::now() + *most);
        }
        let mut state = this.exchange.state();
        match &frame {
            None => {
                this.ended = true;
                state.end();
            }
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref().filter(|_| state.keeps) {
                    state.body.extend_from_slice(data);
                }
                if this.body.is_end_stream() {
                    state.end();
                }
            }
            Some(Err(_)) => {}
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.ended
    }

    fn size_hint(&self) -> SizeHint {
        Body::size_hint(&self.body)
    }
}
