//! Lanes of a route that carry the requests of others, for a part of an object
//! or to delete several ones.
use super::{deletes::Request, integrity::Checker, mixed::Choice};
use spt_driver_s3::{
    Client, RequestError, list,
    multipart::{self, Action, Part},
    pieces::Pieces,
    range,
};
use spt_engine::{Connection, Failure};
use std::future::{Future, ready};

/// Why a request has failed, and whether the step can go on.
pub(crate) type Trouble = (Failure, RequestError);

pub(crate) trait Carrier: Connection {
    /// Get the data of the next request ready to be sent, which may have to
    /// wait for memory.
    fn load(&mut self, _data: &[u8]) -> impl Future<Output = Result<(), Trouble>> {
        ready(Ok(()))
    }
    /// Connect to where the route leads, which [Connection::try_acquire] has
    /// chosen.
    fn open(&mut self) -> impl Future<Output = Result<(), RequestError>>;
    /// There is nothing to request there any more.
    fn leave(&mut self) {}
    /// Choose the route again that the lane has left, or another one if that
    /// leads nowhere any more.
    fn regain(&mut self) -> bool {
        self.try_acquire()
    }
    /// Send one request for the range of `reply` on this connection.
    fn read(
        &mut self,
        path: &str,
        version: &mut String,
        reply: &mut range::Reply,
    ) -> impl Future<Output = Result<(), RequestError>>;
    /// Likewise, for some parts of an object, or all of it. This ends with the
    /// number of their bytes.
    fn pieces(
        &mut self,
        path: &str,
        version: &mut String,
        pieces: Pieces<'_>,
    ) -> impl Future<Output = Result<u64, RequestError>>;
    /// Likewise, to delete objects.
    fn remove(&mut self, request: &mut Request) -> impl Future<Output = Result<(), RequestError>>;
    /// Likewise, to store a part of an object. [Self::load] had the same data.
    fn put(
        &mut self,
        path: &str,
        part: Part<'_>,
        data: &[u8],
        reply: &mut multipart::Reply,
    ) -> impl Future<Output = Result<(), Trouble>>;
    /// Likewise, to start or to end an object with parts.
    fn manage(
        &mut self,
        path: &str,
        action: Action<'_>,
        reply: &mut multipart::Reply,
    ) -> impl Future<Output = Result<(), RequestError>>;
    /// Get a page of a listing, which is an operation of the lane itself. It
    /// went through [Connection::prepare] like any other one.
    fn list(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> impl Future<Output = Result<list::Page, RequestError>>;
    /// The last answer's latency and time to its first byte.
    fn times(&self) -> [u64; 2];
    /// What the next operation of a mixed step does, which is not one of a
    /// carried request.
    fn assign(&mut self, _choice: Choice) {}
    /// Another attempt of an operation of the lane itself begins, after so many
    /// `tries`.
    fn attempt(&mut self, _tries: u32) {}
    /// Only in metadata mode.
    fn checker(&mut self) -> Option<&mut Checker> {
        None
    }
    /// The client of the last request, or of the next one that the lane has a
    /// route for.
    fn requester(&mut self) -> Option<&mut Client>;
}

/// A lane with a single client, whose connection leads to where that wants.
pub(crate) trait Direct: Connection {
    fn client(&self) -> &Client;
    fn client_mut(&mut self) -> &mut Client;
    fn assign(&mut self, _choice: Choice) {}
    fn attempt(&mut self, _tries: u32) {}
    fn checker(&mut self) -> Option<&mut Checker> {
        None
    }
    fn requester(&mut self) -> Option<&mut Client> {
        Some(self.client_mut())
    }
}

impl<C: Direct> Carrier for C {
    async fn open(&mut self) -> Result<(), RequestError> {
        let connected = self.client_mut().open().await;
        connected.map_err(|_| RequestError::Transport)
    }

    async fn read(
        &mut self,
        path: &str,
        version: &mut String,
        reply: &mut range::Reply,
    ) -> Result<(), RequestError> {
        let client = self.client_mut();
        client.read_range(path, version, reply).await
    }

    async fn pieces(
        &mut self,
        path: &str,
        version: &mut String,
        pieces: Pieces<'_>,
    ) -> Result<u64, RequestError> {
        let client = self.client_mut();
        client.request_pieces(path, version, pieces).await
    }

    async fn remove(&mut self, request: &mut Request) -> Result<(), RequestError> {
        request.send(self.client_mut()).await
    }

    async fn put(
        &mut self,
        path: &str,
        part: Part<'_>,
        data: &[u8],
        reply: &mut multipart::Reply,
    ) -> Result<(), Trouble> {
        let client = self.client_mut();
        let sent = client.put_part::<true>(path, part, data, reply).await;
        let stored = sent.and_then(|_| reply.check_part().inspect_err(|e| client.refute(*e)));
        stored.map_err(|reason| (Failure::Storage, reason))
    }

    async fn manage(
        &mut self,
        path: &str,
        action: Action<'_>,
        reply: &mut multipart::Reply,
    ) -> Result<(), RequestError> {
        let client = self.client_mut();
        client.manage_upload::<true>(path, action, reply).await
    }

    async fn list(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError> {
        self.client_mut().list::<false>(bucket, request).await
    }

    fn times(&self) -> [u64; 2] {
        [self.client().latency_us(), self.client().ttfb_us()]
    }

    fn assign(&mut self, choice: Choice) {
        Direct::assign(self, choice);
    }

    fn attempt(&mut self, tries: u32) {
        Direct::attempt(self, tries);
    }

    fn checker(&mut self) -> Option<&mut Checker> {
        Direct::checker(self)
    }

    fn requester(&mut self) -> Option<&mut Client> {
        Direct::requester(self)
    }
}
