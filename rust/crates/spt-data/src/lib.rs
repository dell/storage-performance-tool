//! Deterministic SPT payload generation bit-for-bit compatible with Java `SeedDataInput` / `DataInput`.

mod bounds;
mod bucket_set;
mod canonical;
mod evaluated;
mod items;
mod layers;
mod manifest;
mod manifest_size;
pub use manifest::MAX_ROW as MAX_ITEM_ROW;
pub use manifest_size::{MANIFEST_HEADER, manifest_size};
mod names;
mod naming;
pub use naming::{Names, repeat_names};
mod payload;
mod search;
mod state;

pub use bounds::{SizeBounds, size_exponent};
pub use bucket_set::BucketSet;
pub use canonical::{Origin, is_manifest, visit_manifest};
pub use evaluated::{Text, UNLISTABLE};
pub use items::{ItemError, ItemPlan, Items, Once, Told, UNLISTED, is_in};
pub use layers::{Layers, Wanted};
pub use manifest::{item_size, open_existing, visit_inventory};
pub use payload::{DataInput, PreparedPayload};
pub use search::Search;
pub use spt_integrity::publish::open as open_inventory;
pub use state::{Change, State};
use thiserror::Error;

/// Default SPT hex seed (`defaults.yaml`: `item.data.input.seed: 7a42d9c483244167`).
pub const DEFAULT_SEED: u64 = 0x7a42_d9c4_8324_4167;
/// Default ring buffer layer size (`4 MiB`).
pub const DEFAULT_LAYER_SIZE: usize = 4 * 1024 * 1024;
/// Chunk size used for compressibility zero-fill and dedup-resistance stamping (`4 KiB`).
pub const CHUNK_SIZE: usize = 4096;

#[derive(Debug, Error)]
pub enum DataError {
    #[error("compressibility must be finite and in [0.0, 100.0], got {0}")]
    InvalidCompressibility(f64),
    #[error("layer size must be > 0 and <= 2 GiB, got {0}")]
    InvalidLayerSize(usize),
}

/// Exact port of `com.github.akurilov.commons.math.MathUtil.xorShift(long)`.
#[inline]
pub const fn xor_shift(mut x: u64) -> u64 {
    x ^= x << 21;
    x ^= x >> 35;
    x ^= x << 4;
    x
}

/// FNV-1a 64-bit hash used for `item.data.dedupable = false` per-4KiB chunk stamping.
#[inline]
pub fn fnv1a_64(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    fnv1a_continue(OFFSET_BASIS, bytes)
}

#[inline]
fn fnv1a_continue(mut hash: u64, bytes: &[u8]) -> u64 {
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

/// Immutable deterministic payload ring buffer (4 MiB default).
#[derive(Debug, Clone)]
pub struct SeedRingBuffer {
    buf: Vec<u8>,
    compressibility: f64,
    dedupable: bool,
}

impl SeedRingBuffer {
    pub fn new(
        seed: u64,
        layer_size: usize,
        compressibility: f64,
        dedupable: bool,
    ) -> Result<Self, DataError> {
        Self::validate(layer_size, compressibility)?;
        let mut buf = vec![0u8; layer_size];
        generate_data(&mut buf, seed, compressibility);
        Ok(Self {
            buf,
            compressibility,
            dedupable,
        })
    }

    /// Of data that somebody else has. Further layers are still generated.
    pub(crate) fn of(buf: Vec<u8>, compressibility: f64) -> Self {
        Self {
            buf,
            compressibility,
            dedupable: true,
        }
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.buf
    }

    fn validate(layer_size: usize, compressibility: f64) -> Result<(), DataError> {
        if !compressibility.is_finite() || !(0.0..=100.0).contains(&compressibility) {
            return Err(DataError::InvalidCompressibility(compressibility));
        }
        if layer_size == 0 || layer_size > i32::MAX as usize {
            return Err(DataError::InvalidLayerSize(layer_size));
        }
        Ok(())
    }

    pub fn default_ring() -> Self {
        Self::new(DEFAULT_SEED, DEFAULT_LAYER_SIZE, 0.0, true).expect("valid default ring")
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    #[inline]
    pub fn is_dedupable(&self) -> bool {
        self.dedupable
    }

    #[inline]
    pub fn compressibility(&self) -> f64 {
        self.compressibility
    }

    /// Returns a contiguous slice starting at `offset % len` of length `min(remaining, len - start)`.
    #[inline]
    pub fn slice_at(&self, offset: usize, len: usize) -> &[u8] {
        let start = offset % self.buf.len();
        let avail = self.buf.len() - start;
        let take = len.min(avail);
        &self.buf[start..start + take]
    }
}

/// Bit-for-bit port of `com.dell.spt.base.data.DataInput.generateData(ByteBuffer, long, double)`.
pub fn generate_data(out: &mut [u8], seed: u64, compressibility: f64) {
    let ring_size = out.len();
    let uncompressible_chunk = (CHUNK_SIZE as f64 * (1.0 - compressibility / 100.0)) as usize;
    let mut word = seed;
    let mut pos = 0usize;

    while pos < ring_size {
        let current_chunk = CHUNK_SIZE.min(ring_size - pos);
        let current_uncomp = uncompressible_chunk.min(current_chunk);
        let words = current_uncomp / 8;

        for i in 0..words {
            let start = pos + i * 8;
            out[start..start + 8].copy_from_slice(&word.to_be_bytes());
            word = xor_shift(word);
        }

        let tail = current_uncomp - words * 8;
        if tail > 0 {
            let bytes = word.to_be_bytes();
            let start = pos + words * 8;
            out[start..start + tail].copy_from_slice(&bytes[..tail]);
            word = xor_shift(word);
        }

        let zero_start = pos + current_uncomp;
        let zero_end = pos + current_chunk;
        if zero_start < zero_end {
            out[zero_start..zero_end].fill(0);
        }
        pos += current_chunk;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xor_shift_matches_java_mathutil() {
        // First word written is DEFAULT_SEED itself (big-endian), second is xorShift(DEFAULT_SEED).
        let w0 = DEFAULT_SEED;
        let w1 = xor_shift(w0);
        let expected_w1 = {
            let a = w0 ^ (w0 << 21);
            let b = a ^ (a >> 35);
            b ^ (b << 4)
        };
        assert_eq!(w1, expected_w1);
        assert_ne!(w1, 0);

        let ring = SeedRingBuffer::new(DEFAULT_SEED, 4096, 0.0, true).unwrap();
        assert_eq!(&ring.slice_at(0, 8), &w0.to_be_bytes());
        assert_eq!(&ring.slice_at(8, 8), &w1.to_be_bytes());
    }

    #[test]
    fn compressibility_zero_fills_chunk_tail() {
        let ring = SeedRingBuffer::new(DEFAULT_SEED, 4096, 50.0, true).unwrap();
        let data = ring.slice_at(0, 4096);
        assert!(data[..2048].iter().any(|&b| b != 0));
        assert!(data[2048..].iter().all(|&b| b == 0));
    }

    #[test]
    fn validates_compressibility_bounds() {
        assert!(SeedRingBuffer::new(DEFAULT_SEED, 4096, -0.1, true).is_err());
        assert!(SeedRingBuffer::new(DEFAULT_SEED, 4096, 100.1, true).is_err());
        assert!(SeedRingBuffer::new(DEFAULT_SEED, 4096, f64::NAN, true).is_err());
    }
}
