use super::*;
use spt_data::PreparedPayload;

struct Slot {
    route: usize,
    client: Client,
    counts: evidence::Counts,
}

pub(crate) struct Lane {
    plan: Arc<Plan>,
    paths: Arc<Paths>,
    ordinal: usize,
    turn: usize,
    slots: Vec<Slot>,
    active: usize,
    epoch: Option<u64>,
    pending: Option<Attempt>,
    index: u64,
    size: usize,
    path: String,
    scratch: Vec<u8>,
    payload: Option<PreparedPayload>,
}

#[derive(Clone, Copy)]
enum Attempt {
    Queued,
    Claimed,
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
    pub(super) fn new(work: &Work, ordinal: usize) -> Self {
        Self {
            plan: work.step.plan.clone(),
            paths: work.paths.clone(),
            ordinal,
            turn: 0,
            slots: Vec::new(),
            active: 0,
            epoch: None,
            pending: None,
            index: 0,
            size: 0,
            path: String::with_capacity(128),
            scratch: Vec::new(),
            payload: None,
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

impl Connection for Lane {
    const DEFER_CLAIM: bool = true;

    fn try_acquire(&mut self) -> bool {
        let preferred = self.paths.choose(self.ordinal, &mut self.turn);
        if self.reserve(preferred) {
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
        (1..count).any(|offset| self.reserve(first + (preferred - first + offset) % count))
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        self.pending = Some(Attempt::Queued);
        let mut epoch = self.epoch.take();
        let plan = &self.plan;
        let index = plan.items.len().map_or(index, |n| index % n);
        self.index = plan
            .shuffle
            .as_ref()
            .map_or(index, |order| order.row(index));
        self.size = plan
            .items
            .path(self.index, &mut self.path)
            .map_err(Failure::Fatal)?;
        if plan.op == OpType::Create {
            self.payload = Some(
                plan.items
                    .prepare_payload(self.index, &self.path, &mut self.scratch)
                    .map_err(Failure::Fatal)?,
            );
        }
        let slot = &mut self.slots[self.active];
        let gate = &self.paths.routes[slot.route].gate;
        // A reserved keep-alive socket can retire during a rate wait.
        // Reconnect on this same path before making the dispatch claim.
        if self.paths.throttled && epoch.is_none() && !slot.client.try_reuse() {
            epoch = Some(gate.lock().unwrap().epoch());
        }
        if let Some(epoch) = epoch
            && !backoff::connect(&mut slot.client, gate, &self.paths.failing, epoch).await
        {
            plan.storage_error.get_or_init(|| RequestError::Transport);
            return Err(Failure::Storage);
        }
        Ok(())
    }

    fn claimed(&mut self) {
        self.pending = Some(Attempt::Claimed);
    }

    async fn issue(&mut self, _: u64) -> Result<Sample, Failure> {
        let plan = &self.plan;
        let client = &mut self.slots[self.active].client;
        let (method, data) = match plan.op {
            OpType::Create => (
                "PUT",
                plan.items
                    .payload_bytes(self.payload.take().expect("prepared body"), &self.scratch),
            ),
            OpType::Read => ("GET", &[] as &[u8]),
            OpType::Delete => ("DELETE", &[] as &[u8]),
            _ => return Err(Failure::Fatal("unsupported operation".into())),
        };
        let bytes = client
            .request_connected(method, &self.path, data)
            .await
            .map_err(|reason| {
                plan.storage_error.get_or_init(|| reason);
                Failure::Storage
            })?;
        if let Some(output) = &plan.output {
            plan.items
                .write_row(
                    &mut *output.lock().unwrap(),
                    self.index,
                    &self.path,
                    self.size,
                )
                .map_err(|_| Failure::Fatal("cannot persist item handoff".into()))?;
        }
        Ok(Sample {
            bytes,
            latency_us: client.latency_us(),
            first_byte_us: Some(client.ttfb_us()),
        })
    }

    fn settled(&mut self, result: Option<&Sample>) {
        self.pending = None;
        let counts = &mut self.slots[self.active].counts;
        if let Some(sample) = result {
            counts.succeeded += 1;
            counts.bytes += sample.bytes;
        } else {
            counts.failed += 1;
        }
    }
}

impl Drop for Lane {
    fn drop(&mut self) {
        if let Some(attempt) = self.pending {
            let counts = &mut self.slots[self.active].counts;
            match attempt {
                Attempt::Queued => counts.interrupted += 1,
                Attempt::Claimed => counts.unresolved += 1,
            }
        }
        for slot in &self.slots {
            self.paths.flush(slot);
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
