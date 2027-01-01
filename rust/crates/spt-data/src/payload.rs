//! The bytes of new objects.
use crate::{CHUNK_SIZE, SeedRingBuffer, generate_data, xor_shift};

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
        Ok((scratch, PreparedPayload(None)))
    }
}
