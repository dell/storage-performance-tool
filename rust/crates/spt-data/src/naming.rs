use crate::items::{integer, join, setting};
use crate::{fnv1a_64, fnv1a_continue, xor_shift};
use serde_json::Value;
use std::cell::RefCell;
use std::sync::Mutex;

/// ItemNameInputBuilder advances before the first item. RANDOM feeds the
/// absolute signed remainder (not the raw xorShift word) back into xorShift.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Sequence {
    seed: i64,
    modulus: i64,
    step: Option<i32>,
}

impl Sequence {
    fn advance(self, id: i64) -> i64 {
        let next = match self.step {
            Some(step) => id.wrapping_add(i64::from(step)),
            None => xor_shift(id as u64) as i64,
        };
        (next % self.modulus).abs()
    }

    /// The first ID and the step of a sequence that only adds to it. After the
    /// first signed step, a nonnegative, non-overflowing increment reduces to
    /// modular addition and is directly indexable.
    #[inline(always)]
    fn ascending(self) -> Option<(u64, u64)> {
        let step = self.step?;
        (step >= 0 && self.modulus - 1 <= i64::MAX - i64::from(step))
            .then(|| (self.advance(self.seed) as u64, step as u64))
    }
}

// One immutable sequence block per worker. A step only shares the recurrence
// cursor when crossing blocks, not on each path, body or output operation.
const BLOCK: usize = 256;
const SEED_LIMIT: usize = 1 << 16;
// A binary long with an optional sxxxxxxx/ base-36 shard label.
const SUFFIX_BYTES: usize = u64::BITS as usize + 9;
struct Block {
    sequence: Sequence,
    number: u64,
    ids: [i64; BLOCK],
}

thread_local! {
    static LOCAL: RefCell<Option<Block>> = const { RefCell::new(None) };
}

pub(crate) struct Naming {
    sequence: Sequence,
    prefix: String,
    radix: u64,
    shards: u64,
    checkpoints: Mutex<Checkpoints>,
}

impl Naming {
    pub(crate) fn new(n: &Value) -> Result<Self, String> {
        let radix = integer(&n["radix"], 36)?;
        let length = integer(&n["length"], 12)?;
        let shards = integer(&n["shards"], 0)?;
        if !(2..=36).contains(&radix)
            || !(0..=i32::MAX as i64).contains(&length)
            || !(0..=i32::MAX as i64).contains(&shards)
        {
            return Err("invalid item.naming radix, length or shard count".into());
        }
        let step = match setting(&n["type"], "random")?.to_ascii_lowercase().as_str() {
            "serial" => Some(
                i32::try_from(integer(&n["step"], 1)?).map_err(|_| "invalid item.naming.step")?,
            ),
            "random" => None,
            _ => return Err("invalid item.naming.type".into()),
        };
        let seed = if step.is_none() && n["seed"].is_null() {
            // Unmerged embedding configurations have no clock expression.
            // Never give every item the absorbing xorShift state by default.
            use std::hash::{BuildHasher, RandomState};
            RandomState::new().hash_one(0u64) as i64
        } else {
            integer(&n["seed"], 0)?
        };
        // Match Java's narrowing conversion from Math.pow, including saturation.
        let modulus = (radix as f64).powf(length as f64) as i64;
        Ok(Self {
            sequence: Sequence {
                seed,
                modulus,
                step,
            },
            prefix: setting(&n["prefix"], "")?.to_owned(),
            radix: radix as u64,
            shards: shards as u64,
            checkpoints: Mutex::new(Checkpoints::new(seed)),
        })
    }

    /// Names that nothing else gives. Another step can have the same settings,
    /// and may have created the objects that this one must not touch.
    pub(crate) fn apart(mut self) -> Self {
        use std::hash::{BuildHasher, RandomState};
        let token = RandomState::new().hash_one(0u64);
        // Zero follows itself, and would give all of them the same name.
        if self.sequence.step.is_none() && self.sequence.seed == 0 {
            let seed = (token >> 1 | 1) as i64;
            self.sequence.seed = seed;
            self.checkpoints = Mutex::new(Checkpoints::new(seed));
        }
        let mut bytes = [0; u64::BITS as usize];
        // All have the same length, so none of them is the start of another.
        let start = digits(&mut bytes, token, 36, 13);
        self.prefix
            .push_str(std::str::from_utf8(&bytes[start..]).unwrap());
        self.prefix.push('-');
        self
    }

    pub(crate) fn id(&self, index: u64) -> u64 {
        let seq = self.sequence;
        if let Some((first, step)) = seq.ascending() {
            let modulus = seq.modulus as u64;
            return match index.checked_mul(step).and_then(|n| n.checked_add(first)) {
                Some(id) => id % modulus,
                None => ((first as u128 + index as u128 * step as u128) % modulus as u128) as u64,
            };
        }
        let number = index / BLOCK as u64;
        LOCAL.with_borrow_mut(|slot| {
            if slot
                .as_ref()
                .is_none_or(|b| b.sequence != seq || b.number != number)
            {
                let mut id = self.checkpoints.lock().unwrap().start(seq, number);
                let ids = std::array::from_fn(|_| {
                    id = seq.advance(id);
                    id
                });
                *slot = Some(Block {
                    sequence: seq,
                    number,
                    ids,
                });
            }
            slot.as_ref().unwrap().ids[index as usize % BLOCK] as u64
        })
    }

    fn base<'a>(&self, id: u64, paths: &'a [String]) -> &'a str {
        &paths[((id / self.shards.max(1)) % paths.len() as u64) as usize]
    }

    pub(crate) fn prefix(&self) -> &str {
        &self.prefix
    }

    pub(crate) fn path(&self, index: u64, paths: &[String], buf: &mut String) {
        let id = self.id(index);
        join(buf, self.base(id, paths), &self.prefix);
        buf.push_str(self.suffix(id, &mut [0; SUFFIX_BYTES]));
    }

    /// A path that is as long as any other, or any of the first `count`.
    pub(crate) fn longest(&self, paths: &[String], count: Option<u64>, buf: &mut String) {
        let base = paths.iter().max_by_key(|path| path.len());
        join(buf, base.map_or("", String::as_str), &self.prefix);
        let seq = self.sequence;
        let highest = seq.modulus as u64 - 1;
        // Serial IDs grow until the sequence starts again.
        let id = match (seq.ascending(), count) {
            (Some((first, step)), Some(count)) => count
                .saturating_sub(1)
                .checked_mul(step)
                .and_then(|n| n.checked_add(first))
                .map_or(highest, |last| last.min(highest)),
            _ => highest,
        };
        buf.push_str(self.suffix(id, &mut [0; SUFFIX_BYTES]));
    }

    fn suffix<'a>(&self, id: u64, bytes: &'a mut [u8; SUFFIX_BYTES]) -> &'a str {
        let mut start = digits(bytes, id, self.radix, 1);
        if self.shards != 0 {
            start -= 1;
            bytes[start] = b'/';
            start = digits(&mut bytes[..start], id % self.shards, 36, 7);
            start -= 1;
            bytes[start] = b's';
        }
        std::str::from_utf8(&bytes[start..]).unwrap()
    }

    pub(crate) fn object_id(&self, id: u64, path: &str) -> Result<u64, String> {
        // DataItemImpl hashes the original name before Operation.result adds
        // the destination. Include the prefix exactly as given, even if rooted.
        let mut bytes = [0; SUFFIX_BYTES];
        let suffix = self.suffix(id, &mut bytes);
        if !path.ends_with(suffix) {
            return Err("path does not match item ID".into());
        }
        Ok(fnv1a_continue(
            fnv1a_64(self.prefix.as_bytes()),
            suffix.as_bytes(),
        ))
    }
}

fn digits(bytes: &mut [u8], mut n: u64, radix: u64, width: usize) -> usize {
    const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut start = bytes.len();
    loop {
        start -= 1;
        bytes[start] = DIGITS[(n % radix) as usize];
        n /= radix;
        if n == 0 && bytes.len() - start >= width {
            break;
        }
    }
    start
}

// Retain at most 512 KiB of block seeds even on an unlimited run. Replaying
// from a sparse checkpoint also makes late completions and rewinds exact.
struct Checkpoints {
    stride: u64,
    seeds: Vec<i64>,
    latest: (u64, i64),
}

impl Checkpoints {
    fn new(seed: i64) -> Self {
        Self {
            stride: 1,
            seeds: vec![seed],
            latest: (0, seed),
        }
    }

    fn start(&mut self, seq: Sequence, number: u64) -> i64 {
        let slot = (number / self.stride).min(self.seeds.len() as u64 - 1);
        // Keep forward progress O(1) per block after thinning, even on a
        // long duration run. An older completion never moves this cursor.
        let (start, mut id) = if number >= self.latest.0 {
            self.latest
        } else {
            (slot * self.stride, self.seeds[slot as usize])
        };
        for block in start..number {
            for _ in 0..BLOCK {
                id = seq.advance(id);
            }
            if (block + 1).is_multiple_of(self.stride) {
                if self.seeds.len() == SEED_LIMIT {
                    for i in 0..SEED_LIMIT / 2 {
                        self.seeds[i] = self.seeds[2 * i];
                    }
                    self.seeds.truncate(SEED_LIMIT / 2);
                    self.stride *= 2;
                }
                self.seeds.push(id);
            }
        }
        if number > self.latest.0 {
            self.latest = (number, id);
        }
        id
    }
}

/// TargetBucketSet chooses a member by ID after dividing out naming shards.
pub(crate) fn destinations(config: &Value) -> Result<Vec<String>, String> {
    let base = setting(&config["item"]["output"]["path"], "")?;
    let target = &config["storage"]["targetBucket"];
    let count = integer(&target["count"], 1)?;
    let names = match &target["names"] {
        Value::Null => &[][..],
        Value::Array(names) if names.len() == 1 && names[0] == "" => &[],
        Value::Array(names) => names.as_slice(),
        _ => return Err("invalid storage.targetBucket.names".into()),
    };
    if !(1..=1000).contains(&count) || names.len() > 1000 || (!names.is_empty() && count > 1) {
        return Err("invalid storage.targetBucket count or names".into());
    }
    if count == 1 && names.is_empty() {
        return Ok(vec![base.to_owned()]);
    }
    let normalized = if names.len() == 1 {
        base.trim_start_matches('/')
    } else {
        base.trim_matches('/')
    };
    let (bucket, rest) = normalized.split_at(normalized.find('/').unwrap_or(normalized.len()));
    if names.is_empty() {
        if bucket.is_empty() {
            return Err("target bucket set requires item.output.path".into());
        }
        return Ok((0..count).map(|i| format!("/{bucket}-{i}{rest}")).collect());
    }
    let mut result = Vec::with_capacity(names.len());
    for name in names {
        let name = name.as_str().ok_or("invalid target bucket name")?;
        if name.is_empty()
            || name.contains(['/', ',', '%', '\\', '?', '#', '{', '}'])
            || name.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err("invalid target bucket name".into());
        }
        let root = if names.len() == 1 && !base.is_empty() && !base.starts_with('/') {
            ""
        } else {
            "/"
        };
        let path = format!("{root}{name}{rest}");
        if result.contains(&path) {
            return Err("duplicate target bucket name".into());
        }
        result.push(path);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_thinning_preserves_rewind_and_forward_cursor() {
        let seq = Sequence {
            seed: 13,
            modulus: 997,
            step: Some(1),
        };
        let expected = |n: u64| (13 + n as i64 * BLOCK as i64) % 997;
        let mut cache = Checkpoints::new(seq.seed);
        for n in [SEED_LIMIT as u64 + 7, 3, 120, SEED_LIMIT as u64 + 8] {
            assert_eq!(cache.start(seq, n), expected(n));
        }
        assert_eq!(cache.stride, 2);
        assert_eq!(cache.seeds.len(), SEED_LIMIT / 2 + 5);
    }
}
