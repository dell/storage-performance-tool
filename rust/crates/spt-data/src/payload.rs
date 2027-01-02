//! The bytes of new objects.
use crate::items::{ItemError, fixed_size, integer, setting};
use crate::{
    CHUNK_SIZE, DEFAULT_LAYER_SIZE, DEFAULT_SEED, Layers, SeedRingBuffer, generate_data, layers,
};
use serde_json::Value;
use spt_integrity::publish::open;
use std::io::Read;

/// A prepared CREATE body. Keep the lane's scratch unchanged until the
/// request has consumed it. Contiguous unstamped data stays in the ring.
#[derive(Clone, Copy)]
pub struct PreparedPayload(pub(crate) Option<(usize, usize)>);

/// Where the bytes of an object or of one of its parts come from.
pub(crate) struct Content {
    pub offset: u64,
    pub size: usize,
    pub layer: i32,
    /// What the stamp of each chunk begins with.
    pub stamp: Option<u64>,
}

impl Content {
    #[inline]
    pub fn fill<'a>(
        self,
        ring: &'a SeedRingBuffer,
        scratch: &'a mut Vec<u8>,
    ) -> Result<(&'a [u8], PreparedPayload), String> {
        let Self {
            offset,
            size,
            layer,
            stamp,
        } = self;
        let start = (offset % ring.len() as u64) as usize;
        let first = ring.slice_at(start, size);
        if layer == 0 && stamp.is_none() && first.len() == size {
            return Ok((first, PreparedPayload(Some((start, size)))));
        }
        scratch.clear();
        let reserve = if layer == 0 {
            size
        } else {
            size.max(ring.len())
        };
        scratch
            .try_reserve_exact(reserve)
            .map_err(|_| "cannot allocate item payload")?;
        if layer == 0 {
            scratch.extend_from_slice(first);
            while scratch.len() < size {
                scratch.extend_from_slice(ring.slice_at(0, size - scratch.len()));
            }
        } else {
            let seed = layers::seed(ring, layer).ok_or("layer too small for derived seed")?;
            scratch.resize(ring.len(), 0);
            generate_data(scratch, seed, ring.compressibility());
            scratch.rotate_left(start);
            scratch.truncate(size);
            while scratch.len() < size {
                scratch.extend_from_within(..(size - scratch.len()).min(scratch.len()));
            }
        }
        if let Some(hash) = stamp {
            self::stamp(scratch, hash, offset);
        }
        Ok((scratch, PreparedPayload(None)))
    }
}

/// Make each chunk of the data of an object different from any other. `offset`
/// is where they begin in the data of the step.
pub(crate) fn stamp(data: &mut [u8], hash: u64, offset: u64) {
    for (i, chunk) in data.chunks_mut(CHUNK_SIZE).enumerate() {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&hash.to_be_bytes());
        bytes[8..].copy_from_slice(&offset.wrapping_add((i * CHUNK_SIZE) as u64).to_be_bytes());
        let n = chunk.len().min(bytes.len());
        chunk[..n].copy_from_slice(&bytes[..n]);
    }
}

enum Initial {
    Seed(u64),
    File(String),
}

/// The settings about the bytes of objects, those of `item.data.input` and
/// `item.data.dedupable`.
pub struct DataInput {
    initial: Initial,
    /// Of a layer.
    size: usize,
    /// How many further layers are kept.
    cache: usize,
    compressibility: f64,
    dedupable: bool,
}

impl DataInput {
    pub fn parse(config: &Value) -> Result<Self, String> {
        let data = &config["item"]["data"];
        let input = &data["input"];
        let layer = &input["layer"];
        let size = fixed_size(&layer["size"], DEFAULT_LAYER_SIZE)
            .ok_or("invalid item.data.input.layer.size")?;
        let cache = integer(&layer["cache"], 16)?;
        let cache = usize::try_from(cache).ok().filter(|cache| *cache > 0);
        let seed = match &input["seed"] {
            Value::Null => DEFAULT_SEED,
            Value::String(s) => {
                i64::from_str_radix(s, 16).map_err(|_| "invalid item.data.input.seed")? as u64
            }
            _ => return Err("item.data.input.seed must be a hexadecimal string".into()),
        };
        let compressibility = match &input["compressibility"] {
            Value::Null => 0.,
            v => v
                .as_f64()
                .ok_or("invalid item.data.input.compressibility")?,
        };
        let dedupable = match &data["dedupable"] {
            Value::Null => true,
            v => v.as_bool().ok_or("invalid item.data.dedupable")?,
        };
        let initial = match setting(&input["file"], "")? {
            "" => Initial::Seed(seed),
            file => Initial::File(file.to_owned()),
        };
        if matches!(initial, Initial::File(_)) && !dedupable {
            return Err(
                "item.data.dedupable=false needs generated data, without an item.data.input.file"
                    .into(),
            );
        }
        SeedRingBuffer::validate(size, compressibility).map_err(|e| e.to_string())?;
        Ok(Self {
            initial,
            size,
            cache: cache.ok_or("item.data.input.layer.cache must be positive")?,
            compressibility,
            dedupable,
        })
    }

    pub fn is_dedupable(&self) -> bool {
        self.dedupable
    }

    /// The initial layer.
    pub(crate) fn ring(&self) -> Result<SeedRingBuffer, ItemError> {
        match &self.initial {
            Initial::Seed(seed) => {
                let (size, zeros) = (self.size, self.compressibility);
                SeedRingBuffer::new(*seed, size, zeros, self.dedupable)
                    .map_err(|e| ItemError::Configuration(e.to_string()))
            }
            // As in v5, none of its layers gets additional zeros.
            Initial::File(path) => read(path, self.size)
                .map(|data| SeedRingBuffer::of(data, 0.))
                .map_err(|reason| {
                    ItemError::Inventory(format!("cannot use item.data.input.file, {reason}"))
                }),
        }
    }

    /// All layers, for operations on objects that exist already.
    pub fn layers(&self) -> Result<Layers, ItemError> {
        Ok(Layers::new(self.ring()?, self.cache)?)
    }
}

/// The first `size` bytes of a file, which are repeated if it has fewer.
fn read(path: &str, size: usize) -> Result<Vec<u8>, String> {
    // This does not wait for somebody to write into a pipe.
    let open = open(path.as_ref()).and_then(|file| Ok((file.metadata()?, file)));
    let (about, file) = open.map_err(|e| format!("which cannot be opened ({})", e.kind()))?;
    if !about.is_file() {
        return Err("which is not a regular file".into());
    }
    let mut data = Vec::new();
    data.try_reserve_exact(size)
        .map_err(|_| "as there is no memory for it")?;
    (file.take(size as u64).read_to_end(&mut data))
        .map_err(|e| format!("which cannot be read ({})", e.kind()))?;
    if data.is_empty() {
        return Err("which is empty".into());
    }
    while data.len() < size {
        data.extend_from_within(..(size - data.len()).min(data.len()));
    }
    Ok(data)
}
