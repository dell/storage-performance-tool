//! Loads that change what their objects have, and repeat them. As in v5, the
//! next operation on an object waits until the one before it has ended.
//! Otherwise nobody could say what the object has in the end.
use super::{by_bucket::Located, gone::Gone, *};
use spt_data::State;
use std::{future::poll_fn, pin::Pin, task::Poll};
use tokio::{
    sync::{AcquireError, OwnedSemaphorePermit, Semaphore},
    task::{unconstrained, yield_now},
};

/// Objects can share a place, where they only wait without need. This many are
/// enough that lanes hardly ever do.
const PLACES: u64 = 1 << 16;

pub(crate) struct Serial {
    places: Box<[Arc<Semaphore>]>,
    /// Who gets its turn first also comes first to its object.
    order: Mutex<()>,
}

/// The turn of an operation, and the right to its object.
type Turn = (u64, OwnedSemaphorePermit);

/// For that right.
type Waits = Pin<Box<dyn Future<Output = Result<OwnedSemaphorePermit, AcquireError>> + Send>>;

impl Serial {
    pub fn new(rows: u64) -> Self {
        let places = (0..rows.clamp(1, PLACES)).map(|_| Arc::new(Semaphore::new(1)));
        Self {
            places: places.collect(),
            order: Mutex::new(()),
        }
    }

    /// Wait for the next turn whose object is not gone. None once all are.
    async fn next(&self, gone: &Gone, row: impl Fn(u64) -> u64) -> Option<Turn> {
        let mut skipped = 0u32;
        while !gone.is_over() {
            if let Some(turn) = self.one(gone, &row).await {
                return Some(turn);
            }
            skipped += 1;
            if skipped.is_multiple_of(1024) {
                // The other lanes have to answer in between.
                yield_now().await;
            }
        }
        None
    }

    /// Take one turn. None if its object is gone.
    async fn one(&self, gone: &Gone, row: impl Fn(u64) -> u64) -> Option<Turn> {
        let mut waits: Option<(u64, Waits)> = None;
        let turn = poll_fn(|cx| {
            if let Some((turn, permit)) = &mut waits {
                let permit = permit.as_mut().poll(cx);
                return permit.map(|permit| Some((*turn, permit.ok()?)));
            }
            let _order = self.order.lock().unwrap();
            let turn = gone.draw();
            let row = row(turn);
            if gone.has(row) {
                return Poll::Ready(None);
            }
            let place = &self.places[(row % self.places.len() as u64) as usize];
            if let Ok(permit) = place.clone().try_acquire_owned() {
                return Poll::Ready(Some((turn, permit)));
            }
            // The first poll is the one that gets in line.
            let mut permit: Waits = Box::pin(unconstrained(place.clone().acquire_owned()));
            let now = permit.as_mut().poll(cx);
            waits = Some((turn, permit));
            now.map(|permit| Some((turn, permit.ok()?)))
        });
        // The operation that had the object may have failed.
        turn.await.filter(|(turn, _)| !gone.has(row(*turn)))
    }
}

pub(crate) struct Lane<C> {
    lane: C,
    plan: Arc<Plan>,
    /// What the object in a row was before it got other content, which nobody
    /// has asked for yet.
    before: Option<(u64, State)>,
    /// The right to the object of the operation.
    held: Option<OwnedSemaphorePermit>,
}

impl<C> Lane<C> {
    /// Give the object of this turn the content that the operation sends. It
    /// can still end before that, so this comes as late as possible.
    fn renew(&mut self, turn: u64) {
        let plan = &self.plan;
        let gone = plan.gone.as_ref();
        if plan.renews && gone.is_some_and(|gone| gone.comes_again(turn)) {
            let row = plan.row(turn);
            let before = plan.items.renew(row, fastrand::u64(..));
            self.before = before.map(|before| (row, before));
        }
    }

    /// Nobody asks for the new content after all.
    fn undo(&mut self) {
        if let Some((row, before)) = self.before.take() {
            self.plan.items.restore(row, before);
        }
    }
}

impl<C> Drop for Lane<C> {
    fn drop(&mut self) {
        self.undo();
    }
}

impl<C: Located> Located for Lane<C> {
    fn path(&self) -> &str {
        self.lane.path()
    }
}

impl<C: Connection> Connection for Lane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const TIME_FROM_CLAIM: bool = C::TIME_FROM_CLAIM;
    const WAITS: bool = true;

    async fn admit(&mut self, _: u64) -> Option<u64> {
        self.held = None;
        let plan = &self.plan;
        let serial = plan.serial.as_ref().expect("a load with one at a time");
        let gone = plan.gone.as_ref().expect("a load that repeats its objects");
        let (turn, held) = serial.next(gone, |index| plan.row(index)).await?;
        self.held = Some(held);
        if C::WAITS {
            // All turns are chosen here, but this one may have to wait.
            return self.lane.admit(turn).await;
        }
        Some(turn)
    }

    fn ready(&mut self) -> bool {
        self.lane.ready()
    }

    fn try_acquire(&mut self) -> bool {
        self.lane.try_acquire()
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        self.renew(index);
        let prepared = self.lane.prepare(index).await;
        if prepared.is_err() {
            self.undo();
        }
        prepared
    }

    fn claimed(&mut self) {
        // From here on, an operation that does not succeed has failed.
        self.before = None;
        self.lane.claimed();
    }

    fn settled(&mut self, result: Option<&Sample>) {
        self.lane.settled(result);
        self.held = None;
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        if C::DEFER_CLAIM {
            // The others learn of a failure only when it is settled.
            return self.lane.issue(index).await;
        }
        self.renew(index);
        let before = self.before.take();
        let result = self.lane.issue(index).await;
        if matches!(result, Err(Failure::Fatal(_))) {
            self.before = before;
            self.undo();
        }
        self.held = None;
        result
    }

    fn has_failed(&mut self) -> bool {
        self.lane.has_failed()
    }

    fn began(&self) -> Option<Instant> {
        self.lane.began()
    }
}

/// A load whose operations have an object for themselves, on any route.
pub(crate) struct Serially<W>(pub Arc<W>, pub Arc<Plan>);

impl<W: Workload> Workload for Serially<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(Lane {
            lane: self.0.connect(shard, lane)?,
            plan: self.1.clone(),
            before: None,
            held: None,
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.0.record(shard, duration, result);
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, AtomicU64};

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_object_has_one_operation_at_a_time() {
        const ROWS: u64 = 5;
        let gone = Arc::new(Gone::counted(ROWS));
        let serial = Arc::new(Serial::new(ROWS));
        let busy: Arc<[AtomicU32; 5]> = Arc::default();
        let last: Arc<[AtomicU64; 5]> = Arc::default();
        let lanes: Vec<_> = (0..16)
            .map(|lane| {
                let (gone, serial) = (gone.clone(), serial.clone());
                let (busy, last) = (busy.clone(), last.clone());
                tokio::spawn(async move {
                    for i in 0..500 {
                        let next = serial.next(&gone, |turn| turn % ROWS).await;
                        let Some((turn, held)) = next else {
                            return;
                        };
                        let row = (turn % ROWS) as usize;
                        assert_eq!(busy[row].fetch_add(1, Relaxed), 0);
                        assert!(last[row].swap(turn, Relaxed) < turn);
                        if (lane + i) % 3 == 0 {
                            yield_now().await;
                        }
                        // All but one of them fail at some point.
                        if i > 200 && row != 2 {
                            gone.add(row as u64);
                        }
                        assert_eq!(busy[row].fetch_sub(1, Relaxed), 1);
                        drop(held);
                    }
                })
            })
            .collect();
        for lane in lanes {
            lane.await.unwrap();
        }
        assert_eq!(gone.lost(), Some((4, 5)));
        gone.add(2);
        let next = serial.next(&gone, |turn| turn % ROWS).await;
        assert!(next.is_none());
    }

    #[tokio::test]
    async fn a_failed_object_goes_to_nobody_who_waits_for_it() {
        let gone = Gone::counted(1);
        let serial = Serial::new(1);
        let (_, held) = serial.next(&gone, |_| 0).await.unwrap();
        let (next, ()) = tokio::join!(serial.next(&gone, |_| 0), async {
            yield_now().await;
            gone.add(0);
            drop(held);
        });
        assert!(next.is_none());
    }
}
