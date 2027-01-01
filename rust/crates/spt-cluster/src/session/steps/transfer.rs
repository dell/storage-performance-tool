use super::StepInput;
use crate::inventory::{CHUNK_BYTES, Description, Inventory, Receiver};
use crate::session::{
    Controller, Phase,
    wire::{self, Begin, Chunk, Empty, step_request::Action},
};
use spt_config::{Config, PARTICIPANT_BYTES};
use spt_core::StepKind;
use std::io::Read;

pub(super) struct Transfer {
    begin: Begin,
    kind: StepKind,
    settings: Vec<u8>,
    inventory: Option<Receiver>,
    deletes: Option<Receiver>,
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

impl Transfer {
    pub(super) fn new(mut begin: Begin, budget: u64) -> Option<Self> {
        let size = begin.settings_bytes as usize;
        if !(1..=PARTICIPANT_BYTES).contains(&size) {
            return None;
        }
        let kind = match wire::StepKind::try_from(begin.kind).ok()? {
            wire::StepKind::Ordinary => StepKind::Ordinary,
            wire::StepKind::Precondition => StepKind::Precondition,
            wire::StepKind::Mixed => StepKind::Mixed,
            wire::StepKind::Pipeline => StepKind::Pipeline,
            wire::StepKind::Weighted => StepKind::Weighted,
        };
        let inventory = match begin.inventory.take() {
            Some(expected) => Some(receiver(expected, budget)?),
            None => None,
        };
        let budget = budget - inventory.as_ref().map_or(0, Receiver::bytes);
        let deletes = match begin.deletes.take() {
            Some(expected) if kind == StepKind::Mixed => Some(receiver(expected, budget)?),
            Some(_) => return None,
            None => None,
        };
        Some(Self {
            begin,
            kind,
            settings: Vec::with_capacity(size),
            inventory,
            deletes,
        })
    }

    pub(super) fn append(&mut self, chunk: Chunk) -> Option<()> {
        let size = self.begin.settings_bytes as usize;
        if chunk.data.is_empty() || chunk.data.len() > CHUNK_BYTES {
            return None;
        }
        if self.settings.len() < size {
            if chunk.offset != self.settings.len() as u64
                || chunk.data.len() > size - self.settings.len()
            {
                return None;
            }
            self.settings.extend_from_slice(&chunk.data);
        } else {
            let mut offset = chunk.offset.checked_sub(size as u64)?;
            let mut open = self.inventory.as_mut();
            if let Some(file) = open.take_if(|file| file.is_complete()) {
                offset = offset.checked_sub(file.bytes())?;
            }
            open.or(self.deletes.as_mut())?
                .append(offset, &chunk.data)
                .ok()?;
        }
        Some(())
    }

    pub(super) fn finish(self) -> Option<StepInput> {
        if self.settings.len() != self.begin.settings_bytes as usize {
            return None;
        }
        Some(StepInput {
            config: Config::decode_participant(&self.settings).ok()?,
            inventory: self.inventory.map(Receiver::finish).transpose().ok()?,
            deletes: self.deletes.map(Receiver::finish).transpose().ok()?,
            output: self.begin.output,
            kind: self.kind,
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
        let settings = input
            .config
            .encode_participant()
            .map_err(|_| "invalid worker settings")?;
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
                settings_bytes: settings.len() as u32,
                inventory: input.inventory.as_ref().map(describe),
                deletes: input.deletes.as_ref().map(describe),
                output: input.output,
                kind: kind.into(),
            }),
            Phase::Receiving,
        )
        .await?;
        let mut offset = 0;
        for data in settings.chunks(CHUNK_BYTES) {
            check()?;
            self.expect_phase(
                step,
                Action::Chunk(Chunk {
                    offset,
                    data: data.to_vec(),
                }),
                Phase::Receiving,
            )
            .await?;
            offset += data.len() as u64;
        }
        for mut inventory in [input.inventory, input.deletes].into_iter().flatten() {
            check()?;
            // At most one chunk queued while waiting for a reply. The reader
            // exits on cancellation when the channel closes.
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let read = tokio::task::spawn_blocking(move || {
                let mut source = inventory.reader().map_err(|_| "cannot open worker input")?;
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
                let len = data.len();
                self.expect_phase(
                    step,
                    Action::Chunk(Chunk { offset, data }),
                    Phase::Receiving,
                )
                .await?;
                offset += len as u64;
            }
            read.await.map_err(|_| "worker input reader stopped")??;
        }
        check()?;
        self.expect_phase(step, Action::Seal(Empty {}), Phase::Preparing)
            .await
    }

    pub async fn poll(&mut self, step: u64) -> Result<Phase, &'static str> {
        Ok(self.poll_progress(step).await?.0)
    }

    pub async fn poll_progress(&mut self, step: u64) -> Result<(Phase, Vec<u8>), &'static str> {
        let reply = self.exchange(step, Action::Poll(Empty {})).await?;
        if reply.part.is_some() {
            return Err("unexpected worker artifact");
        }
        self.accept_part(reply.sequence);
        Ok((reply.phase(), reply.progress))
    }

    pub(crate) async fn setup(&mut self, step: u64, provision: bool) -> Result<(), &'static str> {
        self.expect_phase(
            step,
            Action::Setup(wire::Setup { provision }),
            Phase::Preparing,
        )
        .await
    }

    pub async fn start(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_phase(step, Action::Start(Empty {}), Phase::Running)
            .await
    }

    /// Request step drain while retaining the session for evidence collection.
    pub async fn halt(&mut self, step: u64) -> Result<(), &'static str> {
        match self.step(step, Action::Halt(Empty {})).await? {
            Phase::Running | Phase::Succeeded | Phase::Failed => Ok(()),
            _ => Err("unexpected worker stop phase"),
        }
    }

    pub async fn release(&mut self, step: u64) -> Result<(), &'static str> {
        self.expect_phase(step, Action::Release(Empty {}), Phase::Released)
            .await
    }
}
