use super::{LoadInput, StepInput};
use crate::inventory::{CHUNK_BYTES, Description, Inventory, Receiver};
use crate::session::{
    Controller, Phase,
    wire::{self, Begin, Chunk, Empty, Enough, step_request::Action},
};
use spt_config::{Config, PARTICIPANT_BYTES};
use spt_core::StepKind;
use std::io::Read;

pub(super) struct Transfer {
    kind: StepKind,
    loads: Vec<Incoming>,
    taken: usize,
}

/// A load on its way. The parts come in the order of the fields.
struct Incoming {
    settings: Vec<u8>,
    inventory: Option<Receiver>,
    deletes: Option<Receiver>,
    /// The length that the settings will have.
    size: usize,
    output: bool,
}

fn receiver(expected: wire::Inventory, budget: u64) -> Option<Receiver> {
    let description = Description {
        bytes: expected.size,
        rows: expected.rows,
        sha256: expected.sha256.try_into().ok()?,
    };
    Receiver::new(description, budget).ok()
}

fn describe(inventory: &Inventory) -> wire::Inventory {
    let d = inventory.description();
    wire::Inventory {
        rows: d.rows,
        size: d.bytes,
        sha256: d.sha256.to_vec(),
    }
}

impl Incoming {
    /// Takes what it needs from the budget for lists.
    fn new(load: wire::Load, kind: StepKind, first: bool, budget: &mut u64) -> Option<Self> {
        let size = load.settings_bytes as usize;
        // The later loads of a pipeline get their objects from the first.
        let listed = first || kind != StepKind::Pipeline;
        if !(1..=PARTICIPANT_BYTES).contains(&size)
            || (load.inventory.is_some() && !listed)
            || (load.deletes.is_some() && kind != StepKind::Mixed)
        {
            return None;
        }
        let mut list = |expected: Option<wire::Inventory>| {
            let Some(expected) = expected else {
                return Some(None);
            };
            let list = receiver(expected, *budget)?;
            *budget -= list.bytes();
            Some(Some(list))
        };
        Some(Self {
            inventory: list(load.inventory)?,
            deletes: list(load.deletes)?,
            settings: Vec::with_capacity(size),
            size,
            output: load.output,
        })
    }

    fn finish(self) -> Option<LoadInput> {
        if self.settings.len() != self.size {
            return None;
        }
        Some(LoadInput {
            config: Config::decode_participant(&self.settings).ok()?,
            inventory: self.inventory.map(Receiver::finish).transpose().ok()?,
            deletes: self.deletes.map(Receiver::finish).transpose().ok()?,
            output: self.output,
        })
    }
}

impl Transfer {
    pub(super) fn new(begin: Begin, mut budget: u64) -> Option<Self> {
        let kind = match wire::StepKind::try_from(begin.kind).ok()? {
            wire::StepKind::Ordinary => StepKind::Ordinary,
            wire::StepKind::Precondition => StepKind::Precondition,
            wire::StepKind::Mixed => StepKind::Mixed,
            wire::StepKind::Pipeline => StepKind::Pipeline,
            wire::StepKind::Weighted => StepKind::Weighted,
        };
        if !kind.allows(begin.loads.len()) {
            return None;
        }
        let loads = begin.loads.into_iter().enumerate();
        let loads = loads.map(|(i, load)| Incoming::new(load, kind, i == 0, &mut budget));
        Some(Self {
            kind,
            loads: loads.collect::<Option<_>>()?,
            taken: begin.taken as usize,
        })
    }

    pub(super) fn append(&mut self, chunk: Chunk) -> Option<()> {
        if chunk.data.is_empty() || chunk.data.len() > CHUNK_BYTES {
            return None;
        }
        // The chunk belongs to the first part that is not complete.
        let mut offset = chunk.offset;
        for load in &mut self.loads {
            let received = load.settings.len();
            if received < load.size {
                if offset != received as u64 || chunk.data.len() > load.size - received {
                    return None;
                }
                load.settings.extend_from_slice(&chunk.data);
                return Some(());
            }
            offset = offset.checked_sub(load.size as u64)?;
            for list in [&mut load.inventory, &mut load.deletes]
                .into_iter()
                .flatten()
            {
                if !list.is_complete() {
                    return list.append(offset, &chunk.data).ok();
                }
                offset = offset.checked_sub(list.bytes())?;
            }
        }
        None
    }

    pub(super) fn finish(self) -> Option<StepInput> {
        let loads = self.loads.into_iter().map(Incoming::finish);
        Some(StepInput {
            kind: self.kind,
            loads: loads.collect::<Option<_>>()?,
            taken: self.taken,
        })
    }
}

impl Controller {
    async fn expect_phase(
        &mut self,
        step: u64,
        action: Action,
        phase: Phase,
    ) -> Result<(), &'static str> {
        if self.step(step, action).await? != phase {
            return Err("unexpected worker step phase");
        }
        Ok(())
    }

    /// Start preparation only. Poll until Prepared before issuing Start.
    /// On transfer failure close the session. Do not restart an upload.
    pub async fn prepare(&mut self, step: u64, input: StepInput) -> Result<(), &'static str> {
        self.prepare_while(step, input, || true).await
    }

    // Stop at a command boundary, never by abandoning an in-flight RPC.
    pub(crate) async fn prepare_while(
        &mut self,
        step: u64,
        input: StepInput,
        active: impl Fn() -> bool,
    ) -> Result<(), &'static str> {
        let check = || active().then_some(()).ok_or("worker preparation cancelled");
        check()?;
        let settings = input.loads.iter().map(|load| {
            let settings = load.config.encode_participant();
            settings.map_err(|_| "invalid worker settings")
        });
        let settings = settings.collect::<Result<Vec<_>, _>>()?;
        let loads = input.loads.iter().zip(&settings);
        let loads = loads.map(|(load, settings)| wire::Load {
            settings_bytes: settings.len() as u32,
            inventory: load.inventory.as_ref().map(describe),
            deletes: load.deletes.as_ref().map(describe),
            output: load.output,
        });
        let loads = loads.collect();
        let kind = match input.kind {
            StepKind::Ordinary => wire::StepKind::Ordinary,
            StepKind::Precondition => wire::StepKind::Precondition,
            StepKind::Mixed => wire::StepKind::Mixed,
            StepKind::Pipeline => wire::StepKind::Pipeline,
            StepKind::Weighted => wire::StepKind::Weighted,
        };
        self.expect_phase(
            step,
            Action::Begin(Begin {
                kind: kind.into(),
                loads,
                taken: input.taken.try_into().unwrap_or(u32::MAX),
            }),
            Phase::Receiving,
        )
        .await?;
        let mut offset = 0;
        for (load, settings) in input.loads.into_iter().zip(settings) {
            for data in settings.chunks(CHUNK_BYTES) {
                check()?;
                self.append(step, &mut offset, data.to_vec()).await?;
            }
            for list in [load.inventory, load.deletes].into_iter().flatten() {
                self.send_list(step, &mut offset, list, &check).await?;
            }
        }
        check()?;
        self.expect_phase(step, Action::Seal(Empty {}), Phase::Preparing)
            .await
    }

    async fn append(
        &mut self,
        step: u64,
        offset: &mut u64,
        data: Vec<u8>,
    ) -> Result<(), &'static str> {
        let len = data.len() as u64;
        let chunk = Action::Chunk(Chunk {
            offset: *offset,
            data,
        });
        self.expect_phase(step, chunk, Phase::Receiving).await?;
        *offset += len;
        Ok(())
    }

    async fn send_list(
        &mut self,
        step: u64,
        offset: &mut u64,
        mut list: Inventory,
        check: &impl Fn() -> Result<(), &'static str>,
    ) -> Result<(), &'static str> {
        check()?;
        // At most one chunk queued while waiting for a reply. The reader
        // exits on cancellation when the channel closes.
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let read = tokio::task::spawn_blocking(move || {
            let mut source = list.reader().map_err(|_| "cannot open worker input")?;
            let mut buf = [0; CHUNK_BYTES];
            loop {
                let len = match source.read(&mut buf) {
                    Ok(0) => return Ok::<_, &'static str>(()),
                    Ok(n) => n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => return Err("cannot read worker input"),
                };
                tx.blocking_send(buf[..len].to_vec())
                    .map_err(|_| "worker input cancelled")?;
            }
        });
        while let Some(data) = rx.recv().await {
            check()?;
            self.append(step, offset, data).await?;
        }
        read.await.map_err(|_| "worker input reader stopped")?
    }

    pub async fn poll(&mut self, step: u64) -> Result<Phase, &'static str> {
        Ok(self.poll_progress(step).await?.0)
    }

    pub async fn poll_progress(&mut self, step: u64) -> Result<(Phase, Vec<u8>), &'static str> {
        let reply = self.ask(step).await?;
        Ok((reply.phase(), reply.progress))
    }

    /// Poll for everything that a reply can have.
    pub(crate) async fn ask(&mut self, step: u64) -> Result<wire::StepReply, &'static str> {
        let reply = self.exchange(step, Action::Poll(Empty {})).await?;
        if reply.part.is_some() {
            return Err("unexpected worker artifact");
        }
        self.accept_part(reply.sequence);
        Ok(reply)
    }

    pub(crate) async fn setup(&mut self, step: u64, provision: bool) -> Result<(), &'static str> {
        self.expect_phase(
            step,
            Action::Setup(wire::Setup { provision }),
            Phase::Preparing,
        )
        .await
    }

    pub(crate) async fn adjust(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_phase(step, Action::Adjust(Empty {}), Phase::Preparing)
            .await
    }

    /// End that early. The next answers say what was changed.
    pub(crate) async fn leave(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_phase(step, Action::Halt(Empty {}), Phase::Preparing)
            .await
    }

    pub(crate) async fn validate(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_phase(step, Action::Validate(Empty {}), Phase::Preparing)
            .await
    }

    pub async fn start(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_phase(step, Action::Start(Empty {}), Phase::Running)
            .await
    }

    /// Instead of `start`, if a participant misses something.
    pub(crate) async fn withhold(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_phase(step, Action::Withhold(Empty {}), Phase::Running)
            .await
    }

    /// End the step as its own limit would, or as the `scenario` wants.
    pub(crate) async fn enough(&mut self, step: u64, scenario: bool) -> Result<(), &'static str> {
        let enough = Enough { scenario };
        self.expect_started(step, Action::Enough(enough)).await
    }

    /// Request step drain while retaining the session for evidence collection.
    pub async fn halt(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_started(step, Action::Halt(Empty {})).await
    }

    async fn expect_started(&mut self, step: u64, action: Action) -> Result<(), &'static str> {
        match self.step(step, action).await? {
            Phase::Running | Phase::Succeeded | Phase::Failed => Ok(()),
            _ => Err("unexpected worker stop phase"),
        }
    }

    pub async fn release(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_phase(step, Action::Release(Empty {}), Phase::Released)
            .await
    }
}
