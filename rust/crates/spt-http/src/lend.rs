//! Connections that a client gives away after each request on them.

use super::{Connection, Fault, Response, Stream, Visitor, exchange};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::runtime::{Handle, Id};
use tokio::time::timeout;

/// How long the server has to close a connection that it was told to close.
const GRACE: Duration = Duration::from_secs(1);

/// What becomes of a connection after a request.
#[derive(Clone, Default)]
pub enum After {
    /// Its client sends the next request on it.
    #[default]
    Keep,
    /// The client closes it.
    Close,
    /// The server closes it, which keeps the TIME_WAIT state off the ports of
    /// this host. The request has to ask for that.
    Leave,
    /// Any client of the same runtime can have it that wants to go to the
    /// same place.
    Share(Arc<Idle>, usize),
}

/// The connections to several places that no client has.
pub struct Idle {
    parked: Mutex<HashMap<(Id, usize), Vec<Parked>>>,
    limit: AtomicUsize,
}

pub(super) struct Parked {
    pub stream: Box<Stream>,
    pub since: Instant,
    pub evidence: Option<String>,
}

impl Idle {
    pub fn new(limit: usize) -> Self {
        Self {
            parked: Mutex::default(),
            limit: limit.into(),
        }
    }

    /// Keep one more connection.
    pub fn extend(&self) {
        self.limit.fetch_add(1, Relaxed);
    }

    fn park(&self, place: usize, parked: Parked) {
        let mut all = self.parked.lock().unwrap();
        // A connection belongs to the runtime that opened it.
        if all.values().map(Vec::len).sum::<usize>() < self.limit.load(Relaxed) {
            let place = (Handle::current().id(), place);
            all.entry(place).or_default().push(parked);
        }
    }

    /// The one that was used last, as the server closes the others first.
    pub(super) fn take(&self, place: usize) -> Option<Parked> {
        let place = (Handle::current().id(), place);
        loop {
            let parked = self.parked.lock().unwrap().get_mut(&place)?.pop();
            let mut parked = parked?;
            if !parked.stream.retired() {
                return Some(parked);
            }
        }
    }
}

impl Connection {
    /// Send a request on a stream that nobody keeps for this connection.
    pub(super) async fn request_lent(
        &mut self,
        mut stream: Box<Stream>,
        head: &[u8],
        body: &[u8],
        visit: &mut impl Visitor,
    ) -> Result<Response, Fault> {
        let idle = self.endpoint.options.idle;
        let buffer = &mut self.buffer;
        let mut result = match stream.as_mut() {
            Stream::Plain(s) => exchange(s, idle, head, body, buffer, visit).await,
            Stream::Tls(s) => exchange(s.as_mut(), idle, head, body, buffer, visit).await,
            Stream::Lent(_) => Err(Fault::io("no acquired HTTP connection")),
        }?;
        match &self.endpoint.after {
            After::Leave => {
                tokio::spawn(leave(stream));
            }
            After::Share(idle, place) if !result.close => {
                let parked = Parked {
                    stream,
                    since: Instant::now(),
                    evidence: self.evidence.clone(),
                };
                idle.park(*place, parked);
            }
            _ => {}
        }
        result.close = true;
        Ok(result)
    }
}

/// Wait for the server to close the connection, and close it otherwise.
async fn leave(mut stream: Box<Stream>) {
    async fn end(stream: &mut (impl AsyncRead + Unpin)) {
        let mut rest = [0; 256];
        while stream.read(&mut rest).await.is_ok_and(|n| n > 0) {}
    }
    let closed = async {
        match stream.as_mut() {
            Stream::Plain(s) => end(s).await,
            Stream::Tls(s) => end(s.as_mut()).await,
            Stream::Lent(_) => {}
        }
    };
    let _ = timeout(GRACE, closed).await;
}
