use super::*;
use crate::driver::{
    carrier::{Carrier, Trouble},
    deletes::Request,
    integrity::{Checker, Judge, Subject, Transport},
    mixed::{Choice, Mix},
    retry::Asked,
};
use spt_data::PreparedPayload;
use spt_driver_s3::{
    Named, list,
    multipart::{self, Action, Part},
    pieces::Pieces,
    range::Reply,
};

struct Slot {
    route: usize,
    client: Client,
    counts: evidence::Counts,
}

const UNCHOSEN: &str = "a lane connects to a path that it has given up";

pub(crate) struct Lane {
    plan: Arc<Plan>,
    paths: Arc<Paths>,
    ordinal: usize,
    turn: usize,
    slots: Vec<Slot>,
    active: usize,
    /// The active slot is for the next request. Without that, its path may
    /// have been closed since somebody chose it. Only debug builds use this.
    chosen: bool,
    epoch: Option<u64>,
    pending: Option<Attempt>,
    /// Of the step, or in a mixed one that of the current item.
    op: OpType,
    /// Of the operation, and of its item.
    number: u64,
    index: u64,
    size: usize,
    path: String,
    scratch: Vec<u8>,
    payload: Option<PreparedPayload>,
    // Not a storage failure until the operation is claimed.
    setup_error: Option<RequestError>,
    // Boxed, so that a lane without RDMA only tests one pointer.
    rdma: Option<Box<rdma::LaneState>>,
    // Likewise, only for a step in metadata mode.
    checked: Option<Box<(Checker, Option<Subject>)>>,
    // Likewise, only for a mixed step.
    mixed: Option<Box<Turn>>,
    /// That of the object, if the request can name one. Empty means the latest.
    version: String,
    asked: Asked,
}

/// What a lane of a mixed step does next.
struct Turn {
    rng: fastrand::Rng,
    shard: usize,
    /// What the next operation does, if somebody else has chosen it.
    next: Option<Choice>,
    choice: Option<Choice>,
}

impl Turn {
    /// The gauges of the mix, with the choice that a claimed item had.
    fn gauge<'a>(&'a self, plan: &'a Plan) -> Option<(&'a Mix, usize, &'a Choice)> {
        Some((plan.mix.as_ref()?, self.shard, self.choice.as_ref()?))
    }
}

/// The current path. A payload that was prepared for RDMA moves outside of
/// the request.
struct Route<'a> {
    client: &'a mut Client,
    nic: usize,
    rdma: Option<(&'a mut rdma::LaneState, &'a rdma::Shared)>,
}

impl Transport for Route<'_> {
    async fn exchange(
        &mut self,
        method: &str,
        object: Object<'_>,
        body: &[u8],
        judge: &mut impl Judge,
    ) -> Result<u64, (Failure, RequestError)> {
        if let Some((lane, shared)) = &mut self.rdma
            && let Some(result) = lane
                .send(shared, self.nic, self.client, object, judge)
                .await
        {
            return result;
        }
        self.client
            .request_object::<true>(method, object, body, judge)
            .await
            .map_err(|reason| (Failure::Storage, reason))
    }

    async fn list(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError> {
        self.client.list::<true>(bucket, request).await
    }

    fn refute(&mut self, reason: RequestError) {
        self.client.refute(reason);
    }
}

/// Offer an object that has versions, or a new one that gets one.
async fn send_named(
    lane: &mut rdma::LaneState,
    shared: &rdma::Shared,
    nic: usize,
    client: &mut Client,
    path: &str,
    version: &mut String,
) -> Option<Result<u64, (Failure, RequestError)>> {
    let object = Object {
        version,
        ..Object::plain(path)
    };
    let mut named = Named::default();
    let sent = lane.send(shared, nic, client, object, &mut named).await?;
    Some(sent.and_then(|bytes| match named.replace(version) {
        Ok(()) => Ok(bytes),
        Err(reason) => {
            client.refute(reason);
            Err((Failure::Storage, reason))
        }
    }))
}

#[derive(Clone, Copy)]
enum Attempt {
    Queued,
    Claimed,
    /// It belongs to an operation of somebody else.
    Carried,
}

impl Paths {
    fn choose(&self, ordinal: usize, turn: &mut usize) -> usize {
        let n = self.nics.len();
        let nic = &self.nics[ordinal % n];
        if let Some(share) = nic.share {
            // Within a share assign every Path a lane. Excess Paths are
            // striped across those lanes, with no duplicate open sockets.
            let lane = ordinal / n;
            let index = lane % nic.count + *turn;
            *turn = if index + share < nic.count {
                *turn + share
            } else {
                0
            };
            nic.first + index
        } else {
            let nic = &self.nics[self.next_nic.fetch_add(1, Relaxed) % n];
            nic.first + nic.next_path.fetch_add(1, Relaxed) % nic.count
        }
    }

    fn flush(&self, slot: &Slot) {
        self.routes[slot.route]
            .totals
            .lock()
            .unwrap()
            .add(&slot.counts);
    }
}

impl Lane {
    pub(super) fn new(work: &Bound, ordinal: usize) -> Self {
        Self {
            plan: work.step.plan.clone(),
            paths: work.paths.clone(),
            ordinal,
            turn: 0,
            slots: Vec::new(),
            active: 0,
            chosen: false,
            epoch: None,
            pending: None,
            op: work.step.plan.op,
            number: 0,
            index: 0,
            size: 0,
            path: String::with_capacity(128),
            scratch: Vec::new(),
            payload: None,
            setup_error: None,
            rdma: work
                .paths
                .rdma
                .as_ref()
                .map(|shared| Box::new(rdma::LaneState::new(shared))),
            checked: work.evidence.as_ref().map(|evidence| {
                let shard = ordinal % work.shards;
                let checker = Checker::new(work.step.clone(), evidence.clone(), shard);
                Box::new((checker, None))
            }),
            mixed: work.step.plan.mix.as_ref().map(|_| {
                Box::new(Turn {
                    rng: fastrand::Rng::new(),
                    shard: ordinal % work.shards,
                    next: None,
                    choice: None,
                })
            }),
            version: String::new(),
            asked: Asked::default(),
        }
    }

    fn reserve(&mut self, route: usize) -> bool {
        let cached = self.slots.iter().position(|slot| slot.route == route);
        self.epoch = if cached.is_some_and(|i| self.slots[i].client.try_reuse()) {
            None
        } else {
            let Some(epoch) = self.paths.routes[route]
                .gate
                .lock()
                .unwrap()
                .reserve(&self.paths.failing, self.paths.routes.len())
            else {
                return false;
            };
            Some(epoch)
        };
        self.activate(route, cached);
        true
    }

    fn activate(&mut self, route: usize, cached: Option<usize>) {
        // Bound idle sockets and receive buffers even when one shared
        // permit visits a very large set of endpoints.
        const MAX_CACHED: usize = 8;
        self.active = cached.unwrap_or_else(|| {
            if self.slots.len() == MAX_CACHED {
                self.paths.flush(&self.slots.remove(0));
            }
            self.slots.push(Slot {
                route,
                client: self.paths.routes[route].client.client(),
                counts: Default::default(),
            });
            self.slots.len() - 1
        });
    }
}

impl by_bucket::Located for Lane {
    fn path(&self) -> &str {
        &self.path
    }
}

impl Connection for Lane {
    const DEFER_CLAIM: bool = true;

    fn ready(&mut self) -> bool {
        let checked = self.checked.as_deref_mut();
        checked.is_none_or(|(checker, _)| checker.ready()) && self.plan.goes_on()
    }

    fn try_acquire(&mut self) -> bool {
        let preferred = self.paths.choose(self.ordinal, &mut self.turn);
        if self.reserve(preferred) {
            self.chosen = true;
            return true;
        }
        // An unavailable preference must not pin an item to a closed
        // gate. Exhaust this NIC's paths (all paths in shared mode)
        // exactly once. No attempt has been selected yet.
        let nic = &self.paths.nics[self.ordinal % self.paths.nics.len()];
        let (first, count) = if nic.share.is_some() {
            (nic.first, nic.count)
        } else {
            (0, self.paths.routes.len())
        };
        let mut others = (1..count).map(|offset| first + (preferred - first + offset) % count);
        self.chosen = others.any(|route| self.reserve(route));
        self.chosen
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        debug_assert!(std::mem::take(&mut self.chosen), "{UNCHOSEN}");
        self.pending = Some(Attempt::Queued);
        self.setup_error = None;
        let mut epoch = self.epoch.take();
        let plan = &self.plan;
        let mut waited = self.paths.throttled;
        if let Some((turn, mix)) = self.mixed.as_deref_mut().zip(plan.mix.as_ref()) {
            let choice = match turn.next.take() {
                Some(choice) => choice,
                None => mix.choose(&plan.items, index, &mut turn.rng),
            };
            let choice = turn.choice.insert(choice);
            (self.op, self.index) = (choice.op, choice.row);
            self.size = mix
                .locate(
                    &plan.items,
                    choice,
                    plan.versions,
                    &mut self.path,
                    &mut self.version,
                )
                .map_err(Failure::Fatal)?;
        } else {
            self.number = plan.turn(index).await;
            self.index = plan.row(self.number);
        }
        if self.op == OpType::List {
            self.size = 0;
            if let Some((_, subject)) = self.checked.as_deref_mut() {
                *subject = Some(Subject::Page);
            }
        } else if self.op != OpType::Create
            && let Some((_, subject)) = self.checked.as_deref_mut()
        {
            let record = plan.items.record(self.index).map_err(Failure::Fatal)?;
            record.path(&mut self.path);
            self.size = usize::try_from(record.size)
                .map_err(|_| Failure::Fatal("unsupported object size".into()))?;
            *subject = Some(Subject::Known(record));
        } else if self.mixed.is_none() {
            let named = self.slots[self.active].client.names_versions();
            let (path, version) = (&mut self.path, &mut self.version);
            // As in v5, other steps only name a version to delete it.
            let size = if named || self.op == OpType::Delete {
                plan.items.locate(self.op, self.index, path, version)
            } else {
                plan.items.path(self.index, path)
            };
            self.size = size.map_err(Failure::Fatal)?;
            if named && plan.retry.is_some() {
                self.asked.settle(&mut self.version);
            }
        }
        // A failed PUT can leave its payload. An operation without one of its
        // own would send that to the object that it only wants to read.
        self.payload = None;
        if self.op == OpType::Create {
            let body = plan
                .items
                .prepare_payload(self.index, &self.path, &mut self.scratch)
                .map_err(Failure::Fatal)?;
            self.payload = Some(body);
            if let Some((checker, subject)) = self.checked.as_deref_mut() {
                let payload = plan.items.payload_bytes(body, &self.scratch);
                *subject = Some(Subject::New(checker.describe(payload)));
                waited = true;
            }
        }
        let slot = &mut self.slots[self.active];
        let route = &self.paths.routes[slot.route];
        let gate = &route.gate;
        let mut rdma = self.rdma.as_deref_mut().zip(self.paths.rdma.as_ref());
        if let Some((lane, shared)) = &mut rdma {
            let body = self
                .payload
                .map(|body| plan.items.payload_bytes(body, &self.scratch));
            waited |= lane
                .prepare(
                    shared,
                    route.nic,
                    self.op,
                    self.size,
                    body,
                    self.checked.is_some(),
                )
                .await
                .map_err(|failure| {
                    self.setup_error = Some(RequestError::RdmaPreparation);
                    if let Some(epoch) = epoch {
                        gate.lock().unwrap().abandon(epoch);
                    }
                    match failure {
                        Failure::Fatal(_) => failure,
                        _ => plan.unready(RequestError::RdmaPreparation),
                    }
                })?;
        }
        // A reserved keep-alive socket can retire during a rate wait or a
        // large copy. Reconnect on this same path before the dispatch claim.
        if waited && epoch.is_none() && !slot.client.try_reuse() {
            epoch = Some(gate.lock().unwrap().epoch());
        }
        if let Some(epoch) = epoch
            && !backoff::connect(&mut slot.client, gate, &self.paths.failing, epoch).await
        {
            self.setup_error = Some(RequestError::Transport);
            if let Some((lane, shared)) = rdma {
                lane.withdraw(shared, route.nic)?;
            }
            return Err(plan.unready(RequestError::Transport));
        }
        Ok(())
    }

    fn claimed(&mut self) {
        self.pending = Some(Attempt::Claimed);
        if let Some((mix, shard, choice)) = self.mixed.as_ref().and_then(|t| t.gauge(&self.plan)) {
            mix.begin(shard, choice);
        }
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, _: u64) -> Result<Sample, Failure> {
        let plan = &self.plan;
        let slot = &mut self.slots[self.active];
        let client = &mut slot.client;
        let mut rdma = self.rdma.as_deref_mut().zip(self.paths.rdma.as_ref());
        if let Some((checker, subject)) = self.checked.as_deref_mut() {
            let mut route = Route {
                nic: self.paths.routes[slot.route].nic,
                client,
                rdma,
            };
            let payload = self
                .payload
                .take()
                .map(|body| plan.items.payload_bytes(body, &self.scratch));
            let subject = subject.take().expect("prepared object");
            let bytes = checker
                .perform(
                    plan.op,
                    &mut route,
                    &self.path,
                    payload.unwrap_or_default(),
                    &subject,
                )
                .await?;
            return Ok(Sample {
                bytes,
                latency_us: client.latency_us(),
                first_byte_us: Some(client.ttfb_us()),
            });
        }
        let mut moved = None;
        let special = client.is_special();
        if let Some((lane, shared)) = &mut rdma {
            let nic = self.paths.routes[slot.route].nic;
            let sent = if special && client.names_versions() {
                let version = &mut self.version;
                Box::pin(send_named(lane, shared, nic, client, &self.path, version)).await
            } else {
                lane.send(shared, nic, client, Object::plain(&self.path), &mut ())
                    .await
            };
            moved = sent.transpose().map_err(|trouble| plan.blame(trouble))?;
        }
        let bytes = if let Some(bytes) = moved {
            self.payload = None;
            bytes
        } else {
            let (method, data) = match self.op {
                OpType::Create => (
                    "PUT",
                    plan.items
                        .payload_bytes(self.payload.take().expect("prepared body"), &self.scratch),
                ),
                OpType::Read => ("GET", &[] as &[u8]),
                OpType::Delete => ("DELETE", &[] as &[u8]),
                OpType::Stat => ("HEAD", &[] as &[u8]),
                OpType::Update => ("PUT", &[] as &[u8]),
                _ => return Err(Failure::Fatal("unsupported operation".into())),
            };
            let sent = if special {
                let version = &mut self.version;
                let sent = client.request_special::<true>(method, &self.path, version, data);
                Box::pin(sent).await
            } else if self.version.is_empty() {
                client.request_connected(method, &self.path, data).await
            } else {
                client
                    .request_version::<true>(method, &self.path, &self.version, data)
                    .await
            };
            sent.map_err(|reason| plan.refuse(reason))?
        };
        // Of a mixed step, only what it created.
        if special && self.op == plan.op {
            plan.keep_version(self.number, self.index, &mut self.path, &self.version);
        }
        if let Some(output) = plan.output.as_ref().filter(|_| self.op == plan.op) {
            plan.keep(output, self.number, self.index, &self.path, self.size)?;
        }
        if self.op == OpType::Create
            && let Some((mix, _, choice)) = self.mixed.as_ref().and_then(|t| t.gauge(plan))
        {
            mix.created(choice);
        }
        Ok(Sample {
            bytes,
            latency_us: client.latency_us(),
            first_byte_us: Some(client.ttfb_us()),
        })
    }

    fn settled(&mut self, result: Option<&Sample>) {
        self.close();
        if let Some((mix, shard, choice)) = self.mixed.as_ref().and_then(|t| t.gauge(&self.plan)) {
            mix.end(shard, choice);
        }
        let slot = &mut self.slots[self.active];
        let counts = &mut slot.counts;
        if let Some(sample) = result {
            counts.succeeded += 1;
            counts.bytes += sample.bytes;
            if let Some(lane) = &self.rdma {
                match lane.moved {
                    rdma::Moved::Rdma => counts.over_rdma += 1,
                    rdma::Moved::Http => counts.over_http += 1,
                    rdma::Moved::None => {}
                }
            }
        } else {
            counts.failed += 1;
            self.plan.lose(self.number, self.index);
            // The request may not even have started.
            let mut path = (self.op != OpType::List).then_some(&*self.path);
            if let Some((checker, _)) = self.checked.as_deref() {
                checker.gave_up();
                path = path.or_else(|| Some(checker.prefix()));
            }
            if let Some(reason) = self.setup_error.take() {
                self.plan.refuse(reason);
                // Somebody else knows the prefix of any other listing.
                if let Some(path) = path {
                    slot.client.unsent(self.op, path, &self.version, reason);
                }
                if let Some((lane, shared)) = self.rdma.as_deref_mut().zip(self.paths.rdma.as_ref())
                    && reason == RequestError::RdmaPreparation
                {
                    lane.unprepared(shared, self.paths.routes[slot.route].nic);
                }
            }
        }
    }
}

impl Lane {
    /// Whether there is an attempt that nobody has counted, although the pool
    /// of its NIC may have. There is none any more.
    fn close(&mut self) -> bool {
        let asked = self.rdma.as_mut().is_some_and(|lane| lane.take_asked());
        self.pending.take().is_some() && asked
    }

    /// The request of somebody else has ended.
    fn carried(&mut self, good: bool, bytes: u64) {
        self.close();
        let counts = &mut self.slots[self.active].counts;
        if good {
            counts.succeeded += 1;
            counts.bytes += bytes;
        } else {
            counts.failed += 1;
        }
    }

    /// Give back the memory of a request that is not sent.
    fn withdraw(&mut self) -> Result<(), Failure> {
        let Some((lane, shared)) = self.rdma.as_deref_mut().zip(self.paths.rdma.as_ref()) else {
            return Ok(());
        };
        // Without a slot, nothing was ever prepared.
        self.slots.get(self.active).map_or(Ok(()), |slot| {
            lane.withdraw(shared, self.paths.routes[slot.route].nic)
        })
    }
}

/// Each request of a ranged read is an attempt on its path, and may be on
/// another one than the request before it. So is each that deletes objects or
/// is about a part of one.
impl Carrier for Lane {
    async fn load(&mut self, data: &[u8]) -> Result<(), Trouble> {
        let Some((lane, shared)) = self.rdma.as_deref_mut().zip(self.paths.rdma.as_ref()) else {
            return Ok(());
        };
        self.pending = Some(Attempt::Queued);
        let nic = self.paths.routes[self.slots[self.active].route].nic;
        let size = data.len();
        let ready = lane.prepare(shared, nic, OpType::Create, size, Some(data), false);
        let Err(failure) = ready.await else {
            return Ok(());
        };
        lane.unprepared(shared, nic);
        self.carried(false, 0);
        self.leave();
        Err((failure, RequestError::RdmaPreparation))
    }

    async fn open(&mut self) -> Result<(), RequestError> {
        debug_assert!(std::mem::take(&mut self.chosen), "{UNCHOSEN}");
        self.pending = Some(Attempt::Queued);
        let mut epoch = self.epoch.take();
        let slot = &mut self.slots[self.active];
        let gate = &self.paths.routes[slot.route].gate;
        // It was reserved before the wait for the rate limit.
        if epoch.is_none() && !slot.client.try_reuse() {
            epoch = Some(gate.lock().unwrap().epoch());
        }
        if let Some(epoch) = epoch
            && !backoff::connect(&mut slot.client, gate, &self.paths.failing, epoch).await
        {
            self.carried(false, 0);
            // If that fails, so does the next preparation.
            let _ = self.withdraw();
            return Err(RequestError::Transport);
        }
        Ok(())
    }

    fn leave(&mut self) {
        self.chosen = false;
        // One that the pool of its NIC has counted is an attempt.
        if self.close() {
            self.slots[self.active].counts.interrupted += 1;
        }
        let _ = self.withdraw();
        if let Some(epoch) = self.epoch.take() {
            let route = self.slots[self.active].route;
            self.paths.routes[route].gate.lock().unwrap().abandon(epoch);
        }
    }

    /// The next path in the order would be that of another request.
    fn regain(&mut self) -> bool {
        let last = self.slots.get(self.active).map(|slot| slot.route);
        self.chosen = last.is_some_and(|route| self.reserve(route));
        self.chosen || self.try_acquire()
    }

    async fn read(
        &mut self,
        path: &str,
        version: &mut String,
        reply: &mut Reply,
    ) -> Result<(), RequestError> {
        self.pending = Some(Attempt::Carried);
        let slot = &mut self.slots[self.active];
        let result = slot.client.read_range(path, version, reply).await;
        self.carried(result.is_ok(), reply.span().length());
        if result.is_ok() && self.rdma.is_some() {
            self.slots[self.active].counts.over_http += 1;
        }
        result
    }

    async fn pieces(
        &mut self,
        path: &str,
        version: &mut String,
        pieces: Pieces<'_>,
    ) -> Result<u64, RequestError> {
        self.pending = Some(Attempt::Carried);
        let slot = &mut self.slots[self.active];
        let result = slot.client.request_pieces(path, version, pieces).await;
        self.carried(result.is_ok(), result.unwrap_or_default());
        if result.is_ok() && self.rdma.is_some() {
            self.slots[self.active].counts.over_http += 1;
        }
        result
    }

    async fn remove(&mut self, request: &mut Request) -> Result<(), RequestError> {
        self.pending = Some(Attempt::Carried);
        let slot = &mut self.slots[self.active];
        let result = request.send(&mut slot.client).await;
        self.carried(result.is_ok(), 0);
        result
    }

    async fn put(
        &mut self,
        path: &str,
        part: Part<'_>,
        data: &[u8],
        reply: &mut multipart::Reply,
    ) -> Result<(), Trouble> {
        self.pending = Some(Attempt::Carried);
        let slot = &mut self.slots[self.active];
        let client = &mut slot.client;
        let mut offered = None;
        if let Some((lane, shared)) = self.rdma.as_deref_mut().zip(self.paths.rdma.as_ref()) {
            client.expect_part(reply);
            let object = Object {
                part: Some(part),
                ..Object::plain(path)
            };
            let nic = self.paths.routes[slot.route].nic;
            offered = lane.send(shared, nic, client, object, reply).await;
        }
        let result = match offered {
            Some(result) => result,
            None => {
                let sent = client.put_part::<true>(path, part, data, reply).await;
                sent.map_err(|reason| (Failure::Storage, reason))
            }
        };
        let result = result.and_then(|_| {
            let named = reply.check_part().inspect_err(|e| client.refute(*e));
            named.map_err(|reason| (Failure::Storage, reason))
        });
        self.carried(result.is_ok(), data.len() as u64);
        let counts = &mut self.slots[self.active].counts;
        if let (Ok(()), Some(lane)) = (&result, &self.rdma) {
            match lane.moved {
                rdma::Moved::Rdma => counts.over_rdma += 1,
                _ => counts.over_http += 1,
            }
        }
        result
    }

    async fn manage(
        &mut self,
        path: &str,
        action: Action<'_>,
        reply: &mut multipart::Reply,
    ) -> Result<(), RequestError> {
        self.pending = Some(Attempt::Carried);
        let slot = &mut self.slots[self.active];
        let result = slot.client.manage_upload::<true>(path, action, reply).await;
        self.carried(result.is_ok(), 0);
        result
    }

    async fn list(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError> {
        let client = &mut self.slots[self.active].client;
        client.list::<true>(bucket, request).await
    }

    fn assign(&mut self, choice: Choice) {
        if let Some(turn) = self.mixed.as_deref_mut() {
            turn.next = Some(choice);
        }
    }

    fn attempt(&mut self, tries: u32) {
        self.asked.attempt(tries);
        if let Some(checker) = self.checker() {
            checker.attempt = tries.saturating_add(1);
        }
    }

    fn checker(&mut self) -> Option<&mut Checker> {
        Some(&mut self.checked.as_deref_mut()?.0)
    }

    fn requester(&mut self) -> Option<&mut Client> {
        Some(&mut self.slots.get_mut(self.active)?.client)
    }

    fn times(&self) -> [u64; 2] {
        let client = &self.slots[self.active].client;
        [client.latency_us(), client.ttfb_us()]
    }
}

impl Drop for Lane {
    fn drop(&mut self) {
        if let Some(attempt) = self.pending.take() {
            let counts = &mut self.slots[self.active].counts;
            match attempt {
                Attempt::Queued => counts.interrupted += 1,
                Attempt::Claimed => {
                    counts.unresolved += 1;
                    self.plan.lose(self.number, self.index);
                }
                Attempt::Carried => counts.unresolved += 1,
            }
        }
        // A reserved route that the lane did not use any more.
        self.leave();
        for slot in &self.slots {
            self.paths.flush(slot);
        }
        if let Some((lane, shared)) = self.rdma.as_deref_mut().zip(self.paths.rdma.as_ref()) {
            lane.flush(shared);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn routes(p: usize, counts: &[usize]) -> Paths {
        let mut first = 0;
        let nics = counts
            .iter()
            .enumerate()
            .map(|(i, &count)| {
                let nic = Nic {
                    name: i.to_string(),
                    source: Ipv4Addr::LOCALHOST,
                    numa: None,
                    port: None,
                    share: share(p, counts.len(), i),
                    first,
                    count,
                    next_path: AtomicUsize::new(0),
                };
                first += count;
                nic
            })
            .collect();
        Paths {
            rdma: None,
            nics,
            routes: Vec::new(),
            next_nic: AtomicUsize::new(0),
            failing: AtomicUsize::new(0),
            throttled: false,
            warnings: Vec::new(),
        }
    }

    #[test]
    fn fixed_shares_visit_every_route_with_disjoint_shards() {
        for permits in 3..=24 {
            let paths = routes(permits, &[1, 5, 3]);
            let workers = shards(permits, 3, 3).unwrap();
            let mut visited = [false; 9];
            let mut slots = [0; 3];
            for shard in 0..workers {
                for ordinal in (shard..permits).step_by(workers) {
                    let mut turn = 0;
                    let i = shard % 3;
                    slots[i] += 1;
                    let nic = &paths.nics[i];
                    for _ in 0..5 {
                        let route = paths.choose(ordinal, &mut turn);
                        assert!((nic.first..nic.first + nic.count).contains(&route));
                        visited[route] = true;
                    }
                }
            }
            assert!(visited.into_iter().all(|v| v));
            assert_eq!(
                slots.map(Some),
                std::array::from_fn(|i| paths.nics[i].share)
            );
        }
        assert!(shards(4096, 128, 3).is_err());
    }

    #[test]
    fn shared_permits_rotate_even_when_one_lane_is_busy() {
        let paths = routes(2, &[2, 1, 3]);
        let mut turn = 0;
        let chosen: Vec<_> = (0..9).map(|_| paths.choose(0, &mut turn)).collect();
        assert_eq!(chosen, [0, 2, 3, 1, 2, 4, 0, 2, 5]);
    }
}
