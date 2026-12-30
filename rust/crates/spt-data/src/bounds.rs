//! Smallest and largest item size in each power-of-two range.
/// Enough to size transfer buffers without keeping one entry per item.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SizeBounds {
    pub items: u64,
    /// Ordered by size. Each entry spans one range `(2^(e-1), 2^e]`.
    pub ranges: Vec<[u64; 2]>,
}

pub fn size_exponent(bytes: u64) -> u32 {
    u64::BITS - bytes.saturating_sub(1).leading_zeros()
}

impl SizeBounds {
    pub fn record(&mut self, size: u64) {
        self.items += 1;
        let e = size_exponent(size);
        match self
            .ranges
            .binary_search_by_key(&e, |range| size_exponent(range[1]))
        {
            Ok(i) => {
                let [low, high] = &mut self.ranges[i];
                *low = size.min(*low);
                *high = size.max(*high);
            }
            Err(i) => self.ranges.insert(i, [size, size]),
        }
    }
}
