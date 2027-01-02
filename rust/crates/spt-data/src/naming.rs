use crate::items::{integer, join, setting};
use crate::{fnv1a_64, fnv1a_continue, xor_shift};
use serde_json::Value;
use spt_core::buckets::{MARKERS, can_change};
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

    /// The first `count` IDs of serial names, and whether some of them come
    /// twice beside those that repeat in a run. None if the names are random.
    fn runs(self, count: u64) -> Option<(bool, [Run; 2])> {
        let modulus = self.modulus as u64;
        let step = self.step?;
        let size = u64::from(step.unsigned_abs());
        let run = |first, count| Run {
            first,
            step: size,
            count,
            modulus,
        };
        let first = self.advance(self.seed) as u64;
        if self.ascending().is_some() {
            return Some((false, [run(first, count), run(0, 0)]));
        }
        if step > 0 {
            // They rise until a sum is too large for a signed number, which makes
            // it negative. From there two of them take turns as well, unless the
            // first one is so small that they rise again.
            let rising = count.min((modulus - 1 - first) / size + 1);
            let next = self.advance((first + (rising - rising.min(1)) * size) as i64) as u64;
            let others = count - rising;
            let (twice, others) = match next {
                0 | 1 => (
                    u128::from(others) * u128::from(size) >= u128::from(modulus),
                    others,
                ),
                _ => (others > 1, others.min(1)),
            };
            return Some((twice, [run(first, rising), run(next, others)]));
        }
        // They fall until they pass zero. From there two of them take turns.
        let falling = count.min(first / size + 1);
        let lowest = first - falling.saturating_sub(1) * size;
        let next = self.advance(lowest as i64) as u64;
        let others = count - falling;
        Some((others > 1, [run(lowest, falling), run(next, others.min(1))]))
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

/// So many names are compared one by one.
const COMPARED: u64 = 1 << 20;

/// Nobody waits for more than these of a load without a limit.
const ENDLESS: u64 = 1 << 48;

/// What tells the names that a load generates apart, without their prefix.
#[derive(Clone, Copy)]
pub struct Names {
    sequence: Sequence,
    /// Whether the prefix can be another one each time and nothing says where it
    /// ends. So `1` and `11` are the same name after `11` and `1`.
    open: bool,
}

impl Names {
    pub fn are_open(&self) -> bool {
        self.open
    }
}

/// Whether loads which generate up to so many names each make one of them
/// twice. This is exact for serial names, and looks at the first million of
/// random ones.
pub fn repeat_names(loads: &[(Names, Option<u64>)]) -> bool {
    let runs = loads
        .iter()
        .map(|(names, count)| names.sequence.runs(count.unwrap_or(ENDLESS)));
    if let Some(runs) = runs.collect::<Option<Vec<_>>>() {
        let (twice, runs): (Vec<_>, Vec<_>) = runs.into_iter().unzip();
        let runs: Vec<_> = runs.into_iter().flatten().collect();
        return twice.contains(&true)
            || runs.iter().enumerate().any(|(i, run)| {
                run.repeats() || runs[i + 1..].iter().any(|other| run.meets(other))
            });
    }
    let most = COMPARED / loads.len().max(1) as u64;
    let ids = loads.iter().flat_map(|(names, count)| {
        let mut id = names.sequence.seed;
        (0..count.map_or(most, |n| n.min(most))).map(move |_| {
            id = names.sequence.advance(id);
            id
        })
    });
    let mut ids: Vec<_> = ids.collect();
    ids.sort_unstable();
    ids.windows(2).any(|pair| pair[0] == pair[1])
}

/// The IDs from `first` in steps of `step`, which begin again at `modulus`.
struct Run {
    first: u64,
    step: u64,
    count: u64,
    modulus: u64,
}

impl Run {
    /// After so many steps it is back at the first one.
    fn period(&self) -> u64 {
        self.modulus / common(self.modulus, self.step).0
    }

    fn repeats(&self) -> bool {
        self.count > self.period()
    }

    /// Whether two runs which do not repeat have an ID in common. The shares of
    /// a load only differ in where they start.
    fn meets(&self, other: &Self) -> bool {
        debug_assert!(self.step == other.step && self.modulus == other.modulus);
        let (modulus, period) = (i128::from(self.modulus), i128::from(self.period()));
        let apart = (i128::from(other.first) - i128::from(self.first)).rem_euclid(modulus);
        let (common, inverse) = common(self.modulus, self.step);
        if self.count == 0 || other.count == 0 || apart % i128::from(common) != 0 {
            return false;
        }
        // So many steps lead from the start of this one to that of the other.
        let steps = (apart / i128::from(common) * inverse).rem_euclid(period);
        steps < i128::from(self.count) || period - steps < i128::from(other.count)
    }
}

/// The greatest common divisor, and by what the step has to be multiplied to
/// give it, apart from multiples of the modulus.
fn common(modulus: u64, step: u64) -> (u64, i128) {
    let (mut last, mut rest) = (modulus, step % modulus);
    let (mut before, mut factor) = (0i128, 1i128);
    while rest != 0 {
        let times = i128::from(last / rest);
        (last, rest) = (rest, last % rest);
        (before, factor) = (factor, before - times * factor);
    }
    (last, before)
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

    /// `evaluated` says whether the prefix is more than a text.
    pub(crate) fn names(&self, evaluated: bool) -> Names {
        // What no number can have after the last expression marks its end. So
        // does the slash of a shard.
        let mut end = &*self.prefix;
        while let Some(start) = MARKERS.iter().filter_map(|marker| end.find(*marker)).min()
            && let Some((_, after)) = end[start..].split_once('}')
        {
            end = after;
        }
        let digits = &DIGITS[..self.radix as usize];
        let marked = self.shards != 0 || end.bytes().any(|byte| !digits.contains(&byte));
        Names {
            sequence: self.sequence,
            open: evaluated && can_change(&self.prefix) && !marked,
        }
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

    /// Only the name, as v5 gives it to an object.
    pub(crate) fn name(&self, index: u64, buf: &mut String) {
        buf.push_str(&self.prefix);
        self.end(index, buf);
    }

    /// What comes after the prefix.
    pub(crate) fn end(&self, index: u64, buf: &mut String) {
        buf.push_str(self.suffix(self.id(index), &mut [0; SUFFIX_BYTES]));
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

const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";

fn digits(bytes: &mut [u8], mut n: u64, radix: u64, width: usize) -> usize {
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
