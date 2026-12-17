use crate::manifest::Manifest;
use crate::naming::{Naming, destinations};
use crate::{
    CHUNK_SIZE, DEFAULT_LAYER_SIZE, DEFAULT_SEED, SeedRingBuffer, fnv1a_64, generate_data,
    xor_shift,
};
use serde_json::Value;
use std::io::{self, Write};

/// A step's indexed DATA source. Share it across shards. Indices are zero-based
/// and refer to selection order, independent of dispatch and completion order.
pub struct Items {
    source: Source,
    size: usize,
    paths: Vec<String>,
    ring: Option<SeedRingBuffer>,
}

enum Source {
    Generated(Naming),
    File(Manifest),
}

impl Items {
    /// Takes the merged engine configuration after expression evaluation and
    /// file access checks. The caller owns count limits, recycling and output.
    pub fn from_config(config: &Value, op: &str) -> Result<Self, String> {
        if !matches!(op, "CREATE" | "READ" | "DELETE" | "NOOP") {
            return Err("unsupported data operation".into());
        }
        // serde_json indexing through a scalar returns Null. Reject malformed
        // sections before they could turn a requested file into generated data.
        if !config.is_object() {
            return Err("expected an engine configuration object".into());
        }
        for section in [
            "/item",
            "/item/input",
            "/item/output",
            "/item/naming",
            "/item/data",
            "/item/data/input",
            "/item/data/input/layer",
            "/storage",
            "/storage/targetBucket",
        ] {
            if config
                .pointer(section)
                .is_some_and(|value| !value.is_object())
            {
                return Err(format!("expected object at {section}"));
            }
        }
        let item = &config["item"];
        if !setting(&item["type"], "data")?.eq_ignore_ascii_case("data") {
            return Err("only item.type=data is supported".into());
        }
        let create = op == "CREATE";
        let data = &item["data"];
        let size = fixed_size(&data["size"], 1024 * 1024).ok_or("invalid fixed item.data.size")?;
        let input = &item["input"];
        let file = setting(&input["file"], "")?;
        let path = setting(&input["path"], "")?;
        if !path.is_empty() && (file.is_empty() || create) {
            return Err("item.input.path listing and storage-side copy are unsupported".into());
        }
        // The output destination only applies to CREATE. On later steps the
        // source path is already in the item, even if sharedConfig sets output.
        let paths = if create {
            destinations(config)?
        } else {
            vec![path.to_owned()]
        };
        let source = if file.is_empty() {
            Source::Generated(Naming::new(&item["naming"])?)
        } else {
            if paths.len() > 1 {
                return Err("multiple target buckets require generated items".into());
            }
            Source::File(Manifest::open(file)?)
        };
        let ring = if create {
            Some(payload_ring(data)?)
        } else {
            None
        };
        Ok(Self {
            source,
            size,
            paths,
            ring,
        })
    }

    /// A finite source returns its row count, even for an empty file.
    pub fn len(&self) -> Option<u64> {
        match &self.source {
            Source::Generated(_) => None,
            Source::File(file) => Some(file.len()),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == Some(0)
    }

    /// Configured size for generated items. File items carry their own sizes.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Replace the caller's buffer with the rooted request path.
    pub fn path(&self, index: u64, buf: &mut String) -> Result<usize, String> {
        buf.clear();
        match &self.source {
            Source::Generated(names) => {
                names.path(index, &self.paths, buf);
                Ok(self.size)
            }
            Source::File(file) => file.with_row(index, |row| {
                // OperationImpl takes a path in a READ/DELETE row over input.path.
                let base = if self.ring.is_none() && row.name.rfind('/').is_some_and(|i| i > 0) {
                    ""
                } else {
                    &self.paths[0]
                };
                join(buf, base, row.name);
                row.size
            }),
        }
    }

    /// Returns a slice of the shared ring when possible. Wrapped or stamped
    /// bodies use the caller's reusable operation buffer. Pass the unescaped
    /// path returned by `path`, before HTTP encoding.
    pub fn payload<'a>(
        &'a self,
        index: u64,
        path: &str,
        scratch: &'a mut Vec<u8>,
    ) -> Result<&'a [u8], String> {
        let ring = self.ring.as_ref().ok_or("payload requires CREATE")?;
        let (offset, size, layer, stamp) = match &self.source {
            Source::Generated(names) => {
                let id = names.id(index);
                let stamp = if ring.is_dedupable() {
                    None
                } else {
                    Some(names.object_id(id, path)?)
                };
                (id, self.size, 0, stamp)
            }
            Source::File(file) => file.with_row(index, |row| {
                let stamp = (!ring.is_dedupable()).then(|| fnv1a_64(row.name.as_bytes()));
                (row.offset, row.size, row.layer, stamp)
            })?,
        };
        let start = (offset % ring.len() as u64) as usize;
        let first = ring.slice_at(start, size);
        if layer == 0 && stamp.is_none() && first.len() == size {
            return Ok(first);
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
            // CachedDataInput derives a nonzero layer from the first eight
            // bytes of the actual initial layer, including zero fill.
            let initial = ring
                .slice_at(0, 8)
                .try_into()
                .map_err(|_| "layer too small for derived seed")?;
            let seed = (xor_shift(u64::from_be_bytes(initial)).wrapping_shl(layer as u32)
                ^ layer as u64)
                .swap_bytes();
            scratch.resize(ring.len(), 0);
            generate_data(scratch, seed, ring.compressibility());
            scratch.rotate_left(start);
            scratch.truncate(size);
            while scratch.len() < size {
                scratch.extend_from_within(..(size - scratch.len()).min(scratch.len()));
            }
        }
        if let Some(hash) = stamp {
            for (i, chunk) in scratch.chunks_mut(CHUNK_SIZE).enumerate() {
                let mut bytes = [0; 16];
                bytes[..8].copy_from_slice(&hash.to_be_bytes());
                bytes[8..]
                    .copy_from_slice(&offset.wrapping_add((i * CHUNK_SIZE) as u64).to_be_bytes());
                let n = chunk.len().min(bytes.len());
                chunk[..n].copy_from_slice(&bytes[..n]);
            }
        }
        Ok(scratch)
    }

    /// Write one successful operation in the legacy, headerless Java DATA
    /// format. The caller owns buffering and flush/close error handling.
    pub fn write_row(
        &self,
        writer: &mut impl Write,
        index: u64,
        path: &str,
        size: usize,
    ) -> io::Result<()> {
        if path.is_empty() || path.contains([',', '\r', '\n']) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unrepresentable items.csv name",
            ));
        }
        // A relative CREATE destination stays relative in DataItemImpl.toString().
        let path = if self.ring.is_some()
            && !self.paths[0].is_empty()
            && !self.paths[0].starts_with('/')
        {
            path.strip_prefix('/').unwrap_or(path)
        } else {
            path
        };
        match &self.source {
            Source::Generated(names) => writeln!(writer, "{path},{:x},{size},0/0", names.id(index)),
            Source::File(file) => file
                .with_row(index, |row| {
                    // OperationImpl splits a relative source at the last slash.
                    // Its result joins it back in the same form as the input.
                    let path = if self.ring.is_none()
                        && !row.name.starts_with('/')
                        && row.name.contains('/')
                    {
                        row.name
                    } else {
                        path
                    };
                    row.write(writer, path, size)
                })
                .map_err(io::Error::other)?,
        }
    }
}

// ItemNamePaths.holdsPath and join. Keep empty interior segments and the
// distinction between key "bucket/k" under "/bucket" and full path "/bucket/k".
pub(crate) fn join(buf: &mut String, base: &str, name: &str) {
    let candidate = if base.starts_with('/') {
        name
    } else {
        name.strip_prefix('/').unwrap_or(name)
    };
    let holds = !base.is_empty()
        && candidate
            .strip_prefix(base)
            .is_some_and(|rest| base.ends_with('/') || rest.starts_with('/'));
    if !holds && !base.is_empty() {
        if !base.starts_with('/') {
            buf.push('/');
        }
        buf.push_str(base);
        if !base.ends_with('/') {
            buf.push('/');
        }
        buf.push_str(name.strip_prefix('/').unwrap_or(name));
    } else {
        if !name.starts_with('/') {
            buf.push('/');
        }
        buf.push_str(name);
    }
}

fn payload_ring(data: &Value) -> Result<SeedRingBuffer, String> {
    let input = &data["input"];
    let layer = &input["layer"];
    let size = fixed_size(&layer["size"], DEFAULT_LAYER_SIZE)
        .ok_or("invalid item.data.input.layer.size")?;
    if integer(&layer["cache"], 16)? < 1 {
        return Err("item.data.input.layer.cache must be positive".into());
    }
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
    if !setting(&input["file"], "")?.is_empty() {
        return Err("external item.data.input.file payloads are unsupported".into());
    }
    SeedRingBuffer::new(seed, size, compressibility, dedupable).map_err(|e| e.to_string())
}

pub(crate) fn setting<'a>(v: &'a Value, default: &'a str) -> Result<&'a str, String> {
    if v.is_null() {
        Ok(default)
    } else {
        v.as_str().ok_or_else(|| "expected string setting".into())
    }
}

pub(crate) fn integer(v: &Value, default: i64) -> Result<i64, String> {
    match v {
        Value::Null => Ok(default),
        Value::String(s) => s.parse().map_err(|_| "expected integer setting".into()),
        _ => v.as_i64().ok_or_else(|| "expected integer setting".into()),
    }
}

// BinarySizeFormat accepts IEC labels and the original 1024-based aliases.
fn fixed_size(v: &Value, default: usize) -> Option<usize> {
    match v {
        Value::Null => Some(default),
        Value::String(s) => {
            let split = s
                .find(|c: char| !c.is_ascii_digit() && c != '.')
                .unwrap_or(s.len());
            let (number, suffix) = s.split_at(split);
            let power = match suffix.to_ascii_lowercase().as_str() {
                "" | "b" => 0,
                "k" | "kb" | "kib" => 1,
                "m" | "mb" | "mib" => 2,
                "g" | "gb" | "gib" => 3,
                "t" | "tb" | "tib" => 4,
                "p" | "pb" | "pib" => 5,
                "e" | "eb" | "eib" => 6,
                _ => return None,
            };
            let bytes = number.parse::<f64>().ok()? * (1u64 << (power * 10)) as f64;
            (bytes < (1u64 << 63) as f64).then_some(bytes as usize)
        }
        _ => usize::try_from(v.as_i64()?).ok(),
    }
}
