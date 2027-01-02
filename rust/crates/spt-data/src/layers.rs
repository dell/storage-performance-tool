//! The bytes of objects that exist already, and of their updates.
use crate::{CHUNK_SIZE, SeedRingBuffer, State, generate_data, payload::stamp, xor_shift};
use std::sync::{Arc, Mutex};

/// A layer needs the seed of the ones after it at its start.
pub(crate) const SEED_BYTES: usize = 8;

/// The seed of a further layer, as `CachedDataInput` of v5 derives it from the
/// first bytes of the actual initial one.
pub(crate) fn seed(ring: &SeedRingBuffer, layer: i32) -> Option<u64> {
    let initial = ring.slice_at(0, SEED_BYTES).try_into().ok()?;
    let first = xor_shift(u64::from_be_bytes(initial));
    Some((first.wrapping_shl(layer as u32) ^ layer as u64).swap_bytes())
}

/// All layers of the data of a step. The further ones are made when somebody
/// needs them, and a few of them are kept.
pub struct Layers {
    ring: SeedRingBuffer,
    /// The one that was used last is at the end.
    kept: Mutex<Vec<(i32, Arc<[u8]>)>>,
    most: usize,
}

/// Whose bytes, and which of them.
#[derive(Clone, Copy)]
pub struct Wanted<'a> {
    pub state: &'a State,
    /// What the stamps in them begin with, if each object is different.
    pub stamp: Option<u64>,
    /// The first byte of a range. As in v5, its stamps begin there.
    pub first: u64,
    /// The bytes that are needed of it. They start with a stamp, if any.
    pub from: u64,
    pub size: u64,
}

impl Layers {
    pub(crate) fn new(ring: SeedRingBuffer, most: usize) -> Result<Self, String> {
        if ring.len() < SEED_BYTES {
            return Err(format!(
                "updates and item.data.verify need an item.data.input.layer.size of at least {SEED_BYTES} bytes"
            ));
        }
        Ok(Self {
            ring,
            kept: Mutex::default(),
            most,
        })
    }

    pub fn is_dedupable(&self) -> bool {
        self.ring.is_dedupable()
    }

    fn layer(&self, layer: i32) -> Arc<[u8]> {
        let mut kept = self.kept.lock().unwrap();
        let place = kept.iter().position(|(known, _)| *known == layer);
        let entry = match place {
            Some(place) => kept.remove(place),
            None => {
                if kept.len() == self.most {
                    kept.remove(0);
                }
                let mut data = vec![0; self.ring.len()];
                let seed = seed(&self.ring, layer).expect("a layer with a seed");
                generate_data(&mut data, seed, self.ring.compressibility());
                (layer, data.into())
            }
        };
        let data = entry.1.clone();
        kept.push(entry);
        data
    }

    /// Visit the bytes `from` to `end` of an object, in pieces that are in one
    /// layer without a break. Nobody visits the rest after `false`.
    fn visit(&self, state: &State, from: u64, end: u64, mut visit: impl FnMut(&[u8]) -> bool) {
        let mut at = from;
        let length = self.ring.len() as u64;
        while at < end {
            let (layer, until) = state.layer_at(at);
            let until = until.min(end);
            let further = (layer != 0).then(|| self.layer(layer));
            let data = further.as_deref().unwrap_or(self.ring.bytes());
            while at < until {
                let start = state.offset.wrapping_add(at) % length;
                let size = (until - at).min(length - start);
                if !visit(&data[start as usize..][..size as usize]) {
                    return;
                }
                at += size;
            }
        }
    }

    /// Append the bytes to `out`.
    pub fn fill(&self, wanted: Wanted<'_>, out: &mut Vec<u8>) -> Result<(), &'static str> {
        let Wanted {
            state,
            stamp: hash,
            first,
            from,
            size,
        } = wanted;
        let start = out.len();
        usize::try_from(size)
            .ok()
            .and_then(|size| out.try_reserve_exact(size).ok())
            .ok_or("cannot allocate the data of an update")?;
        self.visit(state, from, from + size, |piece| {
            out.extend_from_slice(piece);
            true
        });
        if let Some(hash) = hash {
            debug_assert!((from - first).is_multiple_of(CHUNK_SIZE as u64));
            stamp(&mut out[start..], hash, state.offset.wrapping_add(from));
        }
        Ok(())
    }

    /// The first byte of the object that is not the same as in `bytes`, which
    /// are those from `at` on.
    pub fn differs(&self, state: &State, at: u64, bytes: &[u8]) -> Option<u64> {
        let (mut done, mut wrong) = (0, None);
        self.visit(state, at, at + bytes.len() as u64, |expected| {
            let found = &bytes[done..][..expected.len()];
            if found != expected {
                let same = found.iter().zip(expected).take_while(|(a, b)| a == b);
                wrong = Some(at + (done + same.count()) as u64);
                return false;
            }
            done += expected.len();
            true
        });
        wrong
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Change, DEFAULT_SEED};

    fn layers(size: usize, dedupable: bool) -> Layers {
        let ring = SeedRingBuffer::new(DEFAULT_SEED, size, 0., dedupable).unwrap();
        Layers::new(ring, 2).unwrap()
    }

    fn all<'a>(state: &'a State, stamp: Option<u64>) -> Wanted<'a> {
        Wanted {
            state,
            stamp,
            first: 0,
            from: 0,
            size: state.size,
        }
    }

    #[test]
    fn an_update_changes_its_cells_only() {
        let layers = layers(100, true);
        let old = State::new(1000, 777, 0);
        let mut before = Vec::new();
        layers.fill(all(&old, None), &mut before).unwrap();
        assert_eq!(layers.differs(&old, 0, &before), None);
        let change: Change = old.draw(3, |n| n - 1).unwrap();
        let new = old.after(&change);
        let mut after = before.clone();
        for (first, size) in old.ranges(&change) {
            let mut bytes = Vec::new();
            let wanted = Wanted {
                state: &new,
                stamp: None,
                first,
                from: first,
                size,
            };
            layers.fill(wanted, &mut bytes).unwrap();
            assert_eq!(layers.differs(&new, first, &bytes), None);
            after[first as usize..][..size as usize].copy_from_slice(&bytes);
        }
        let mut expected = Vec::new();
        layers.fill(all(&new, None), &mut expected).unwrap();
        assert_eq!(after, expected);
        // The last three cells begin with byte 127.
        assert_eq!(layers.differs(&new, 0, &before), Some(127));
        assert_eq!(layers.differs(&old, 100, &after[100..]), Some(127));
        assert_eq!(layers.differs(&old, 0, &after[..127]), None);
    }

    #[test]
    fn layers_are_the_same_if_they_were_forgotten() {
        let layers = layers(64, true);
        let first = layers.layer(1);
        for n in 2..9 {
            assert_ne!(layers.layer(n), first);
            assert!(layers.kept.lock().unwrap().len() <= 2);
        }
        assert_eq!(layers.layer(1), first);
        // That of the payload of a new object.
        assert_eq!(seed(&layers.ring, 0), {
            let initial = xor_shift(DEFAULT_SEED);
            Some(initial.swap_bytes())
        });
        let ring = SeedRingBuffer::new(DEFAULT_SEED, 7, 0., true).unwrap();
        assert!(Layers::new(ring, 1).is_err());
    }

    #[test]
    fn stamps_begin_with_their_range() {
        let layers = layers(4096 * 3, false);
        let object = State::new(5, 20_000, 0);
        let mut whole = Vec::new();
        let wanted = |from, size| Wanted {
            state: &object,
            stamp: Some(0x0102_0304_0506_0708),
            first: 7,
            from,
            size,
        };
        layers.fill(wanted(7, 9000), &mut whole).unwrap();
        assert_eq!(whole[..8], [1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(whole[8..16], 12u64.to_be_bytes());
        assert_eq!(whole[4096 + 8..][..8], 4108u64.to_be_bytes());
        let mut pieces = Vec::new();
        layers.fill(wanted(7, 4096), &mut pieces).unwrap();
        layers
            .fill(wanted(7 + 4096, 9000 - 4096), &mut pieces)
            .unwrap();
        assert_eq!(pieces, whole);
    }
}
