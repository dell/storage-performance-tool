//! Lanes that each list one page after the other, of whichever shard waits.
use super::shards::{Shards, Turn};
use crate::{
    artifacts,
    driver::{Plan, Step, by_bucket, carrier::Carrier},
};
use spt_core::OpType;
use spt_driver_s3::RequestError;
use spt_engine::{ByteProgress, Connection, Failure, Sample, Stop, Workload};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::sleep;

/// How long a lane waits that has no usable route, as in the engine.
const PAUSE: Duration = Duration::from_millis(10);

pub(crate) struct Lane<C> {
    carrier: C,
    step: Arc<Step>,
    shard: usize,
    /// Until the page is there.
    turn: Option<Turn>,
    /// When the engine began to time the page.
    began: Option<Instant>,
}

fn shards(plan: &Plan) -> &Shards {
    plan.shards.as_ref().expect("a step that lists")
}

impl<C> Lane<C> {
    /// The page goes out now, and counts from here on.
    fn start(&self) {
        if let Some(turn) = &self.turn {
            shards(&self.step.plan).start(turn);
        }
    }

    fn fail(&mut self) {
        if let Some(turn) = self.turn.take() {
            shards(&self.step.plan).fail(&turn);
        }
    }
}

impl<C: Carrier> by_bucket::Located for Lane<C> {
    /// There is a single bucket.
    fn path(&self) -> &str {
        ""
    }
}

/// On each route, a page is an operation of its own.
impl<C: Carrier> Connection for Lane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const TIME_FROM_CLAIM: bool = C::TIME_FROM_CLAIM;
    const WAITS: bool = true;

    fn ready(&mut self) -> bool {
        // Without a usable route, nobody else would say so.
        !shards(&self.step.plan).is_over() && self.carrier.ready()
    }

    fn try_acquire(&mut self) -> bool {
        self.carrier.try_acquire()
    }

    async fn admit(&mut self, index: u64) -> Option<u64> {
        let step = self.step.clone();
        let shards = shards(&step.plan);
        self.turn = shards.take()?;
        let mut is_due = !shards.has_rate();
        if is_due && self.turn.is_some() {
            return Some(index);
        }
        // Another lane can have the route while this one waits, and nobody
        // knows whether it still leads anywhere after that.
        self.carrier.leave();
        loop {
            if self.turn.is_none() {
                self.turn = Some(shards.next().await?);
            }
            if !is_due && !shards.pace().await {
                return None;
            }
            is_due = true;
            let turn = self.turn.take()?;
            if self.carrier.regain() {
                self.turn = Some(turn);
                return Some(index);
            }
            shards.give_back(turn);
            sleep(PAUSE).await;
        }
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        self.began = Some(Instant::now());
        let prepared = self.carrier.prepare(index).await;
        if let (Err(_), Some(turn)) = (&prepared, &self.turn)
            && let Some(client) = self.carrier.requester()
        {
            let prefix = shards(&self.step.plan).request(&turn.part).prefix;
            client.unsent(OpType::List, prefix, "", RequestError::Transport);
        }
        prepared
    }

    fn claimed(&mut self) {
        self.carrier.claimed();
        self.start();
        if C::TIME_FROM_CLAIM {
            self.began = Some(Instant::now());
        }
    }

    fn settled(&mut self, result: Option<&Sample>) {
        self.carrier.settled(result);
        // Without a connection, nothing was issued.
        self.fail();
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, _: u64) -> Result<Sample, Failure> {
        if !C::DEFER_CLAIM {
            self.start();
        }
        let step = self.step.clone();
        let shards = shards(&step.plan);
        let part = &self.turn.as_ref().expect("an admitted page").part;
        let began = self.began.take().unwrap_or_else(Instant::now);
        let sent = self
            .carrier
            .list(&shards.bucket, shards.request(part))
            .await;
        let page = sent
            .and_then(|page| {
                let checked = part.check(&page);
                if let (Err(reason), Some(client)) = (checked, self.carrier.requester()) {
                    client.refute(reason);
                }
                checked.map(|()| page)
            })
            .map_err(|reason| {
                self.fail();
                step.plan.refuse(reason)
            })?;
        let turn = self.turn.take().expect("an admitted page");
        let found = shards.advance(turn, page, began.elapsed());
        // The engine records the page right after this.
        let names = found.objects + found.delete_markers;
        step.metrics.meters().mark_listed(self.shard, names);
        let [latency_us, ttfb] = self.carrier.times();
        Ok(Sample {
            bytes: 0,
            latency_us,
            first_byte_us: Some(ttfb),
        })
    }
}

/// A step that lists, on any route.
pub(crate) struct Listed<W> {
    pub work: Arc<W>,
    pub step: Arc<Step>,
    pub id: String,
    pub started: Instant,
}

impl<W: Workload<Client: Carrier>> Workload for Listed<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(Lane {
            carrier: self.work.connect(shard, lane)?,
            step: self.step.clone(),
            shard,
            turn: None,
            began: None,
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.step.record_page(shard, duration, result);
    }
    /// Pages have no size.
    fn byte_progress(&self) -> Option<ByteProgress> {
        None
    }
    fn gives_up(&self) -> bool {
        self.work.gives_up()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        let shards = shards(&self.step.plan);
        let notes = shards.stalled(self.started);
        if !notes.is_empty() {
            artifacts::note(&self.step.directory, &self.id, &notes)
                .map_err(|_| "cannot write the notes of the step")?;
        }
        self.work.tick(in_flight, exhausted || shards.is_over())
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.work.close_window(stop, in_flight);
    }
}
