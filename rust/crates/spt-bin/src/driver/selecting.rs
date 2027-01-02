//! Steps in which each request selects its endpoint. What it takes to get
//! there, such as a lookup or a new connection, is no part of the operation's
//! time, as in v5. An operation that has not got there when the step stops was
//! never attempted.
use super::{
    by_bucket::Located,
    carrier::{Carrier, Trouble},
    deletes::Request,
    integrity::Checker,
    mixed::Choice,
};
use spt_driver_s3::{
    Client, RequestError, list,
    multipart::{self, Action, Part},
    pieces::Pieces,
    range::Reply,
};
use spt_engine::{ByteProgress, Connection, Failure, Sample, Stop, Workload};
use std::sync::Arc;

/// The workload of a single operation on the default route.
pub(crate) struct Selecting<W>(pub Arc<W>);

pub(crate) struct Lane<C>(C);

impl<C: Located> Located for Lane<C> {
    fn path(&self) -> &str {
        self.0.path()
    }
}

impl<C: Connection> Connection for Lane<C> {
    const DEFER_CLAIM: bool = true;
    const TIME_FROM_CLAIM: bool = true;
    const WAITS: bool = C::WAITS;

    async fn admit(&mut self, index: u64) -> Option<u64> {
        self.0.admit(index).await
    }

    fn ready(&mut self) -> bool {
        self.0.ready()
    }

    fn try_acquire(&mut self) -> bool {
        self.0.try_acquire()
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        self.0.prepare(index).await
    }

    fn claimed(&mut self) {
        self.0.claimed();
    }

    fn settled(&mut self, result: Option<&Sample>) {
        self.0.settled(result);
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        self.0.issue(index).await
    }

    fn has_failed(&mut self) -> bool {
        self.0.has_failed()
    }
}

impl<C: Carrier> Carrier for Lane<C> {
    async fn load(&mut self, data: &[u8]) -> Result<(), Trouble> {
        self.0.load(data).await
    }

    async fn open(&mut self) -> Result<(), RequestError> {
        self.0.open().await
    }

    fn leave(&mut self) {
        self.0.leave();
    }

    fn regain(&mut self) -> bool {
        self.0.regain()
    }

    async fn read(
        &mut self,
        path: &str,
        version: &mut String,
        reply: &mut Reply,
    ) -> Result<(), RequestError> {
        self.0.read(path, version, reply).await
    }

    async fn pieces(
        &mut self,
        path: &str,
        version: &mut String,
        pieces: Pieces<'_>,
    ) -> Result<u64, RequestError> {
        self.0.pieces(path, version, pieces).await
    }

    async fn remove(&mut self, request: &mut Request) -> Result<(), RequestError> {
        self.0.remove(request).await
    }

    async fn put(
        &mut self,
        path: &str,
        part: Part<'_>,
        data: &[u8],
        reply: &mut multipart::Reply,
    ) -> Result<(), Trouble> {
        self.0.put(path, part, data, reply).await
    }

    async fn manage(
        &mut self,
        path: &str,
        action: Action<'_>,
        reply: &mut multipart::Reply,
    ) -> Result<(), RequestError> {
        self.0.manage(path, action, reply).await
    }

    async fn list(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError> {
        self.0.list(bucket, request).await
    }

    fn assign(&mut self, choice: Choice) {
        self.0.assign(choice);
    }

    fn attempt(&mut self, tries: u32) {
        self.0.attempt(tries);
    }

    fn checker(&mut self) -> Option<&mut Checker> {
        self.0.checker()
    }

    fn requester(&mut self) -> Option<&mut Client> {
        self.0.requester()
    }

    fn times(&self) -> [u64; 2] {
        self.0.times()
    }
}

impl<W: Workload> Workload for Selecting<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        self.0.connect(shard, lane).map(Lane)
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.0.record(shard, duration, result);
    }
    fn byte_progress(&self) -> Option<ByteProgress> {
        self.0.byte_progress()
    }
    fn gives_up(&self) -> bool {
        self.0.gives_up()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.0.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.0.close_window(stop, in_flight);
    }
}
