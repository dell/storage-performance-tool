//! Ordinary item inventories. Only local callers open paths. A received
//! stream is private to a single authenticated step until admission.
use std::{
    fs::File,
    io::{BufWriter, Read, Seek, Write},
    sync::atomic::{AtomicBool, Ordering},
};

use aws_lc_rs::digest::{Context, SHA256};
use spt_data::ItemPlan;

use crate::LinearPlan;

/// Transfer data leaves space for the command envelope in a control message.
pub const CHUNK_BYTES: usize = 12 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Description {
    pub rows: u64,
    pub bytes: u64,
    pub sha256: [u8; 32],
}

pub struct Inventory {
    file: File,
    description: Description,
}

impl Inventory {
    pub fn description(&self) -> Description {
        self.description
    }

    /// The same file for the controller, to read after the transfer.
    pub fn copy(&self) -> Result<File, String> {
        let copy = self.file.try_clone();
        copy.map_err(|_| "cannot keep private inventory".into())
    }

    /// Rewind for transfer. Expose read access only and cap reads at the declared length.
    pub fn reader(&mut self) -> Result<impl Read + '_, String> {
        self.file.rewind().map_err(|_| "cannot rewind inventory")?;
        Ok(Read::by_ref(&mut self.file).take(self.description.bytes))
    }

    /// The configuration must have the controller's input filename removed.
    /// Build the same checked index for local and transferred inventories.
    pub fn prepare(
        self,
        config: &spt_config::Config,
        op: spt_core::OpType,
    ) -> Result<ItemPlan, spt_data::ItemError> {
        self.prepare_until(config, op, &AtomicBool::new(false))
    }

    /// Like `prepare_until` for a share of a canonical integrity manifest.
    /// An empty share has no header and is an ordinary empty inventory.
    pub fn prepare_manifest(
        self,
        config: &spt_config::Config,
        op: spt_core::OpType,
        stop: &AtomicBool,
    ) -> Result<ItemPlan, spt_data::ItemError> {
        if self.description.rows == 0 {
            return self.prepare_until(config, op, stop);
        }
        ItemPlan::from_manifest(
            config.values(),
            op.as_str(),
            self.file,
            self.description.rows,
            &|| stop.load(Ordering::Acquire),
        )
    }

    /// Index the received file cooperatively, including disk-backed shards.
    /// It is a part of an item file or of a manifest.
    pub fn prepare_until(
        self,
        config: &spt_config::Config,
        op: spt_core::OpType,
        stop: &AtomicBool,
    ) -> Result<ItemPlan, spt_data::ItemError> {
        ItemPlan::from_either(
            config.values(),
            op.as_str(),
            self.file,
            self.description.rows,
            &|| stop.load(Ordering::Acquire),
        )
    }
}

struct Writer {
    file: BufWriter<File>,
    digest: Context,
    bytes: u64,
    rows: u64,
}

impl Writer {
    fn new() -> Result<Self, String> {
        Ok(Self {
            file: BufWriter::new(
                tempfile::tempfile().map_err(|_| "cannot create private inventory")?,
            ),
            digest: Context::new(&SHA256),
            bytes: 0,
            rows: 0,
        })
    }

    fn write(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.file
            .write_all(bytes)
            .map_err(|_| "cannot write private inventory")?;
        self.digest.update(bytes);
        self.bytes += bytes.len() as u64;
        Ok(())
    }

    fn finish(self) -> Result<Inventory, String> {
        Ok(Inventory {
            file: self
                .file
                .into_inner()
                .map_err(|_| "cannot flush private inventory")?,
            description: Description {
                bytes: self.bytes,
                rows: self.rows,
                sha256: self.digest.finish().as_ref().try_into().expect("SHA-256"),
            },
        })
    }
}

/// Manifests that get the records of another one in turn.
struct Shares {
    header: Vec<u8>,
    files: Vec<Writer>,
    next: usize,
}

impl Shares {
    fn new(n: usize) -> Result<Self, String> {
        let mut header = Vec::new();
        spt_integrity::write_record(&mut header, spt_integrity::HEADER);
        Ok(Self {
            header,
            files: (0..n).map(|_| Writer::new()).collect::<Result<_, _>>()?,
            next: 0,
        })
    }

    fn add(&mut self, line: &[u8]) -> Result<(), String> {
        let n = self.files.len();
        let share = &mut self.files[self.next];
        self.next = (self.next + 1) % n;
        if share.rows == 0 {
            share.write(&self.header)?;
        }
        share.write(line)?;
        share.rows += 1;
        Ok(())
    }

    fn finish(self) -> Result<Vec<Inventory>, String> {
        self.files.into_iter().map(Writer::finish).collect()
    }
}

impl LinearPlan<'_> {
    /// Give every participant each n-th record of the canonical integrity
    /// manifest at `path`. A share keeps the order, so with its own header it
    /// is a canonical manifest too. No participant receives any data until
    /// the whole file agrees with what `origin` committed. Also returns that
    /// file, to judge what the participants did with their shares.
    pub fn scatter_manifest(
        &self,
        path: &std::path::Path,
        origin: Option<&spt_data::Origin>,
        mut validate: impl FnMut(&spt_integrity::Record) -> Result<(), String>,
    ) -> Result<(Vec<Inventory>, spt_integrity::Proven), String> {
        let mut shares = Shares::new(self.participants().len())?;
        let whole = spt_data::visit_manifest(path, origin, |record, line| {
            validate(record)?;
            shares.add(line)
        })?;
        Ok((shares.finish()?, whole))
    }

    /// The same for a manifest that is open and checked already.
    pub fn scatter_records(
        &self,
        list: &spt_data::Items,
        mut visit: impl FnMut(&spt_integrity::Record) -> Result<(), String>,
    ) -> Result<Vec<Inventory>, String> {
        let mut shares = Shares::new(self.participants().len())?;
        let mut line = Vec::new();
        list.visit(0..list.len().unwrap_or_default(), |record| {
            visit(&record)?;
            line.clear();
            record.write(&mut line);
            shares.add(&line)
        })?;
        shares.finish()
    }

    /// Scatter once, independent of reader batch size. No participant receives
    /// any data until the entire source and all local writes have succeeded.
    pub fn scatter(&self, source: File, cancel: &AtomicBool) -> Result<Vec<Inventory>, String> {
        let shares = self.divide(source, cancel, |_, _| Ok(()))?;
        self.enough(shares)
    }

    /// Like [Self::scatter] for an item file or a manifest. `validate` judges
    /// the path that `items` gives to each object before it is copied.
    pub fn scatter_checked(
        &self,
        source: &std::path::Path,
        items: &ItemPlan,
        cancel: &AtomicBool,
        validate: impl FnMut(&str) -> Result<(), String>,
    ) -> Result<Vec<Inventory>, String> {
        let file =
            spt_data::open_inventory(source).map_err(|_| "cannot open controller inventory")?;
        self.enough(self.either(file, source, items, cancel, validate)?)
    }

    /// The same for the existing objects of a mixed step. The caller judges a
    /// list without any.
    pub fn scatter_existing(
        &self,
        source: &std::path::Path,
        items: &ItemPlan,
        cancel: &AtomicBool,
        validate: impl FnMut(&str) -> Result<(), String>,
    ) -> Result<Vec<Inventory>, String> {
        let file = spt_data::open_existing(source)?;
        self.either(file, source, items, cancel, validate)
            .map_err(|e| format!("could not be read: {e}"))
    }

    /// The same for an item file that is open. The caller judges whether it has
    /// [Self::enough].
    pub fn scatter_found(
        &self,
        file: File,
        items: &ItemPlan,
        cancel: &AtomicBool,
        mut validate: impl FnMut(&str) -> Result<(), String>,
    ) -> Result<Vec<Inventory>, String> {
        let (mut path, mut once) = (String::new(), items.once());
        let shares = self.divide(file, cancel, |index, row| {
            items.preview_path(Some((index, row)), &mut path)?;
            if let Some(once) = &mut once {
                once.row(index, row)?;
            }
            validate(&path)
        })?;
        if let Some(once) = once {
            once.check()?;
        }
        Ok(shares)
    }

    fn either(
        &self,
        file: File,
        source: &std::path::Path,
        items: &ItemPlan,
        cancel: &AtomicBool,
        mut validate: impl FnMut(&str) -> Result<(), String>,
    ) -> Result<Vec<Inventory>, String> {
        if !spt_data::is_manifest(&file) {
            return self.scatter_found(file, items, cancel, validate);
        }
        let (mut path, mut once) = (String::new(), items.once());
        let divided = self.scatter_manifest(source, None, |record| {
            going_on(cancel)?;
            items.record_path(record, &mut path);
            if let Some(once) = &mut once {
                once.record(record);
            }
            validate(&path)
        });
        let (shares, _) = divided?;
        if let Some(once) = once {
            once.check()?;
        }
        Ok(shares)
    }

    /// Whether the participants can do their work with these shares.
    pub fn enough(&self, shares: Vec<Inventory>) -> Result<Vec<Inventory>, String> {
        let rows: u64 = shares.iter().map(|share| share.description.rows).sum();
        let n = self.participants().len() as u64;
        let load = &self.base.values()["load"];
        let op = &load["op"];
        if rows == 0
            && !op["type"]
                .as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case("delete"))
        {
            return Err("empty item input".into());
        }
        if rows > 0 && rows < n && op["recycle"]["mode"] == true {
            let time = &load["step"]["limit"]["time"];
            let duration = time
                .as_u64()
                .map(std::time::Duration::from_secs)
                .or_else(|| spt_core::parse_duration(time.as_str()?))
                .ok_or("invalid load.step.limit.time")?;
            if duration.is_zero() {
                return Err(
                    "recycling without a time limit requires an item per participant".into(),
                );
            }
        }
        Ok(shares)
    }

    fn divide(
        &self,
        source: File,
        cancel: &AtomicBool,
        mut validate: impl FnMut(u64, &[u8]) -> Result<(), String>,
    ) -> Result<Vec<Inventory>, String> {
        let check = || going_on(cancel);
        let n = self.participants().len();
        let mut files = (0..n)
            .map(|_| {
                check()?;
                Writer::new()
            })
            .collect::<Result<Vec<_>, _>>()?;
        spt_data::visit_inventory(source, |index, row| {
            check()?;
            validate(index, row)?;
            let shard = &mut files[(index % n as u64) as usize];
            shard.write(row)?;
            shard.rows += 1;
            Ok(())
        })?;
        check()?;
        files.into_iter().map(Writer::finish).collect()
    }
}

fn going_on(cancel: &AtomicBool) -> Result<(), String> {
    if cancel.load(Ordering::Acquire) {
        return Err("inventory preparation cancelled".into());
    }
    Ok(())
}

/// Own an unfinished transfer. On any append failure the temporary file is
/// discarded and later chunks cannot make the rejected transfer usable.
pub struct Receiver {
    expected: Description,
    pending: Option<Writer>,
}

impl Receiver {
    pub fn new(expected: Description, byte_limit: u64) -> Result<Self, String> {
        if expected.bytes > byte_limit {
            return Err("inventory exceeds transfer budget".into());
        }
        if (expected.rows == 0) != (expected.bytes == 0) || expected.rows > expected.bytes {
            return Err("invalid inventory description".into());
        }
        Ok(Self {
            expected,
            pending: Some(Writer::new()?),
        })
    }

    /// The length that the sender announced.
    pub fn bytes(&self) -> u64 {
        self.expected.bytes
    }

    pub fn is_complete(&self) -> bool {
        self.pending
            .as_ref()
            .is_some_and(|writer| writer.bytes == self.expected.bytes)
    }

    pub fn append(&mut self, offset: u64, bytes: &[u8]) -> Result<(), String> {
        let mut writer = self.pending.take().ok_or("inventory transfer aborted")?;
        if offset != writer.bytes
            || bytes.is_empty()
            || bytes.len() > CHUNK_BYTES
            || bytes.len() as u64 > self.expected.bytes - writer.bytes
        {
            return Err("unexpected inventory chunk".into());
        }
        writer.write(bytes)?;
        self.pending = Some(writer);
        Ok(())
    }

    /// Even a complete byte stream still needs prepare() to validate rows.
    pub fn finish(self) -> Result<Inventory, String> {
        let mut writer = self.pending.ok_or("inventory transfer aborted")?;
        writer.rows = self.expected.rows;
        let inventory = writer.finish()?;
        if inventory.description != self.expected {
            return Err("incomplete or corrupt inventory transfer".into());
        }
        Ok(inventory)
    }
}
