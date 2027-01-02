//! What updates have made of an object. As in v5, an object has cells of 1, 2,
//! 4, … bytes one after the other, of which the last one can be shorter. An
//! update replaces whole cells, which get their bytes of the next layer of the
//! data. Once all of them have those, that layer is the one of the object.
use crate::manifest::Row;
use std::fmt;

/// What an object has, as far as its item list and the step know.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct State {
    /// Where its bytes begin in each layer.
    pub offset: u64,
    pub size: u64,
    pub(crate) layer: i32,
    /// A bit for each cell that has the next layer already.
    mask: u64,
}

/// What an update does to an object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Change {
    /// The layer of the object when somebody chose the cells.
    layer: i32,
    /// The cells that get the next layer, and those that get the one after it.
    first: u64,
    second: u64,
    /// Where the last byte of the update is, and one more.
    end: u64,
}

/// The cells of an object with this size.
fn count(size: u64) -> u32 {
    u64::BITS - size.leading_zeros()
}

/// A bit for each of the first `n` cells.
fn all(n: u32) -> u64 {
    u64::MAX.checked_shr(u64::BITS - n).unwrap_or(0)
}

/// Choose `n` of the cells in `set`, which has as many. `draw` picks a number
/// below the one that it gets.
fn choose(mut set: u64, n: u32, mut draw: impl FnMut(u64) -> u64) -> u64 {
    let mut chosen = 0;
    for _ in 0..n {
        let mut rest = set;
        for _ in 0..draw(u64::from(set.count_ones())) {
            rest &= rest.wrapping_sub(1);
        }
        let cell = rest.isolate_lowest_one();
        chosen |= cell;
        set &= !cell;
    }
    chosen
}

/// The first byte of each cell in `set`, and the number of its bytes, for an
/// object of `size` bytes.
fn spans(mut set: u64, size: u64) -> impl Iterator<Item = (u64, u64)> {
    std::iter::from_fn(move || {
        let cell = set.isolate_lowest_one();
        set &= !cell;
        let first = cell.checked_sub(1).filter(|first| *first < size)?;
        Some((first, cell.min(size - first)))
    })
}

impl State {
    /// A new object, all of whose bytes have the same layer.
    pub fn new(offset: u64, size: u64, layer: i32) -> Self {
        Self {
            offset,
            size,
            layer,
            mask: 0,
        }
    }

    /// None if the list says something about cells that the object cannot have.
    pub(crate) fn listed(row: &Row<'_>) -> Option<Self> {
        let size = row.size as u64;
        let mask = row.mask()?;
        (mask & !all(count(size)) == 0).then_some(Self {
            offset: row.offset,
            size,
            layer: row.layer,
            mask,
        })
    }

    /// The same object, which has another size than its list says. Its cells
    /// stay as they are.
    pub(crate) fn resized(self, size: u64) -> Self {
        let mask = self.mask & all(count(size));
        Self { size, mask, ..self }
    }

    /// Choose `n` cells to update, first of those that do not have the next
    /// layer yet. None if the object has fewer cells.
    pub fn draw(&self, n: u32, mut draw: impl FnMut(u64) -> u64) -> Option<Change> {
        let cells = count(self.size);
        if n > cells {
            return None;
        }
        let left = !self.mask & all(cells);
        let now = n.min(left.count_ones());
        let first = choose(left, now, &mut draw);
        Some(Change {
            layer: self.layer,
            first,
            second: choose(all(cells) & !first, n - now, draw),
            end: 0,
        })
    }

    /// Choose `n` cells to read, of which all are alike. None as for
    /// [Self::draw].
    pub fn pick(&self, n: u32, draw: impl FnMut(u64) -> u64) -> Option<Change> {
        let cells = count(self.size);
        (n <= cells).then(|| Change {
            layer: self.layer,
            first: choose(all(cells), n, draw),
            second: 0,
            end: 0,
        })
    }

    /// An update of the bytes before `end`, which leaves the cells as they are.
    /// The object can become larger by it.
    pub fn overwrite(&self, end: u64) -> Change {
        Change {
            layer: self.layer,
            first: 0,
            second: 0,
            end,
        }
    }

    /// The first byte and the size of each cell of a change, in the order in
    /// which v5 requests them.
    pub fn ranges(&self, change: &Change) -> impl Iterator<Item = (u64, u64)> + use<> {
        spans(change.first, self.size).chain(spans(change.second, self.size))
    }

    /// The object after the change. Others can have come before it, but this
    /// is of no use to somebody who has several on one object at a time.
    pub fn after(mut self, change: &Change) -> Self {
        self.size = self.size.max(change.end);
        match self.layer.wrapping_sub(change.layer) {
            0 if change.second == 0 => self.mask |= change.first,
            0 => {
                self.mask = change.second;
                self.layer = self.layer.wrapping_add(1);
            }
            1 => self.mask |= change.second,
            _ => {}
        }
        self
    }

    /// The layer of the byte `at`, and where the cell of that byte ends.
    pub(crate) fn layer_at(&self, at: u64) -> (i32, u64) {
        let cell = (at + 1).ilog2();
        let new = self.mask >> cell & 1 == 1;
        let end = 1u64.checked_shl(cell + 1).map_or(u64::MAX, |end| end - 1);
        (self.layer.wrapping_add(i32::from(new)), end)
    }
}

/// The end of a row of an item list. The cells are the bytes of a Java BitSet.
impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:x},{},{:x}/", self.offset, self.size, self.layer)?;
        if self.mask == 0 {
            return f.write_str("0");
        }
        let bytes = self.mask.to_le_bytes();
        let used = (u64::BITS - self.mask.leading_zeros()).div_ceil(8) as usize;
        bytes[..used].iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(size: u64, mask: u64) -> State {
        State {
            mask,
            ..State::new(0, size, 5)
        }
    }

    #[test]
    fn cells_double_in_size() {
        for (size, cells) in [(0, 0), (1, 1), (2, 2), (3, 2), (4, 3), (7, 3), (8, 4)] {
            assert_eq!(count(size), cells, "{size}");
            assert_eq!(all(cells).count_ones(), cells);
        }
        // v5 is one too high here, as it computes with floating point numbers.
        assert_eq!(count((1 << 29) - 1), 29);
        assert_eq!(count(i64::MAX as u64), 63);
        let all = |size| spans(all(count(size)), size).collect::<Vec<_>>();
        assert_eq!(all(0), []);
        assert_eq!(all(8), [(0, 1), (1, 2), (3, 4), (7, 1)]);
        assert_eq!(all(7), [(0, 1), (1, 2), (3, 4)]);
        let object = object(8, 0b101);
        let layers: Vec<_> = (0..8).map(|at| object.layer_at(at)).collect();
        let (new, old) = ((6, 7), (5, 3));
        assert_eq!(layers, [(6, 1), old, old, new, new, new, new, (5, 15)]);
        let last = State::new(0, u64::MAX, 0).layer_at(u64::MAX - 1);
        assert_eq!(last, (0, u64::MAX));
    }

    #[test]
    fn an_update_takes_what_is_left_of_a_layer_first() {
        let mut rng = 7;
        let mut draw = |below| {
            rng = crate::xor_shift(rng);
            rng % below
        };
        let mut all = 0;
        for _ in 0..200 {
            // 15 bytes have 4 cells.
            let object = object(15, 0b0010);
            let change = object.draw(2, &mut draw).unwrap();
            assert_eq!((change.first.count_ones(), change.second), (2, 0));
            assert_eq!(change.first & 0b0010, 0);
            all |= change.first;
            let after = object.after(&change);
            assert_eq!((after.layer, after.mask), (5, 0b0010 | change.first));
            // One is left, and the other two belong to the next layer.
            let next = after.draw(3, &mut draw).unwrap();
            assert_eq!(next.first, 0b1111 & !after.mask);
            assert_eq!(next.second.count_ones(), 2);
            assert_eq!(next.first & next.second, 0);
            let last = after.after(&next);
            assert_eq!((last.layer, last.mask), (6, next.second));
            let sizes: Vec<_> = after.ranges(&next).collect();
            assert_eq!(sizes.len(), 3);
            assert_eq!(object.draw(4, &mut draw).unwrap().second, 0b0010);
            assert_eq!(object.draw(5, &mut draw), None);
        }
        assert_eq!(all, 0b1101);
        let full = object(15, 0b0111);
        let change = full.draw(1, &mut draw).unwrap();
        let after = full.after(&change);
        assert_eq!((after.layer, after.mask), (5, 0b1111));
        let change = after.draw(1, &mut draw).unwrap();
        assert_eq!((change.first, change.second.count_ones()), (0, 1));
        assert_eq!(after.after(&change).layer, 6);
        assert!(object(0, 0).draw(1, &mut draw).is_none());
        assert!(object(0, 0).pick(1, &mut draw).is_none());
        let object = object(15, 0b0001);
        let picked = object.pick(4, &mut draw).unwrap();
        let picked: Vec<_> = object.ranges(&picked).collect();
        assert_eq!(picked, [(0, 1), (1, 2), (3, 4), (7, 8)]);
    }

    #[test]
    fn a_change_that_comes_late_undoes_nothing() {
        let old = object(3, 0b01);
        let never = |_| 0;
        let (one, two) = (old.draw(1, never).unwrap(), old.draw(2, never).unwrap());
        // Each of them has replaced the second cell.
        let after = old.after(&two);
        assert_eq!((after.layer, after.mask), (6, 0b01));
        assert_eq!(after.after(&one), after);
        let after = old.after(&one).after(&two);
        assert_eq!((after.layer, after.mask), (6, 0b01));
        assert_eq!(old.after(&old.overwrite(3)), old);
        let larger = old.after(&old.overwrite(9));
        assert_eq!((larger.size, larger.mask), (9, 0b01));
    }

    #[test]
    fn a_list_has_the_cells_of_an_object() {
        for (row, size, mask) in [
            ("a,ff,300,1f/0", 300, 0),
            ("a,ff,300,1f/0101", 300, 0x101),
            ("a,ff,1,1f/01", 1, 1),
        ] {
            let state = State::listed(&Row::parse(row.as_bytes(), 0).unwrap()).unwrap();
            assert_eq!((state.offset, state.size, state.layer), (255, size, 31));
            assert_eq!(state.mask, mask);
            assert_eq!(format!("a,{state}"), row);
        }
        for row in ["a,0,300,0/0002", "a,0,0,0/1", "a,0,9,0/000000000000000001"] {
            let row = Row::parse(row.as_bytes(), 0).unwrap();
            assert_eq!(State::listed(&row), None);
        }
    }
}
