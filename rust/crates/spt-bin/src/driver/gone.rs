//! What a load that repeats its objects leaves out. As in v5, it does not
//! repeat those on which an operation has failed, and ends without any other.
use std::sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use tokio::{sync::watch, task::yield_now};

/// Turns begin after this if the indexes of the engine come before them, so
/// that the later one of two operations on an object always has the higher
/// number.
const LATER: u64 = 1 << 62;

/// All lanes write this: after a failure, or for each operation of a load whose
/// lanes ask for every turn.
#[repr(align(128))]
struct Turn(AtomicU64);

pub(crate) struct Gone {
    rows: Box<[AtomicU64]>,
    all: u64,
    /// How many have to be left for operations that take the indexes of the
    /// engine. More than there are if each has to ask for its turn.
    whole: u64,
    /// Below this, each index has an object of its own, which nothing can have
    /// happened to.
    fresh: u64,
    left: AtomicU64,
    /// None is left.
    over: watch::Sender<bool>,
    /// The first turn, which is that of the first row.
    first: u64,
    /// The index of the engine in whose place the first turn came.
    since: OnceLock<u64>,
    turn: Turn,
}

impl Gone {
    /// For a load whose lanes ask for each turn.
    pub fn new(rows: u64) -> Self {
        Self {
            rows: (0..rows.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
            all: rows,
            whole: u64::MAX,
            fresh: 0,
            left: AtomicU64::new(rows),
            over: watch::Sender::new(false),
            first: 0,
            since: OnceLock::new(),
            turn: Turn(AtomicU64::new(0)),
        }
    }

    /// For one that takes the indexes of the engine until something is gone.
    pub fn later(rows: u64) -> Self {
        Self {
            whole: rows,
            fresh: rows,
            ..Self::counted(rows)
        }
    }

    /// For one that looks at an object before the operation on it begins, and
    /// has to get the same one then, or that has to know whether it comes again.
    pub fn counted(rows: u64) -> Self {
        let first = LATER.next_multiple_of(rows.max(1));
        Self {
            first,
            turn: Turn(AtomicU64::new(first)),
            ..Self::new(rows)
        }
    }

    /// Whether the objects of this turn had one before, if all turns are
    /// [Self::counted].
    pub fn comes_again(&self, turn: u64) -> bool {
        turn >= self.first + self.all
    }

    fn place(&self, row: u64) -> (&AtomicU64, u64) {
        (&self.rows[(row / 64) as usize], 1 << (row % 64))
    }

    pub fn has(&self, row: u64) -> bool {
        let (word, bit) = self.place(row);
        word.load(Relaxed) & bit != 0
    }

    pub fn add(&self, row: u64) {
        let (word, bit) = self.place(row);
        if word.fetch_or(bit, Relaxed) & bit == 0 && self.left.fetch_sub(1, Relaxed) == 1 {
            self.over.send_replace(true);
        }
    }

    /// Whether nothing is left.
    #[inline(always)]
    pub fn is_over(&self) -> bool {
        self.left.load(Relaxed) == 0
    }

    /// Whether an operation with this index has to ask for a turn.
    #[inline(always)]
    pub fn replaces(&self, index: u64) -> bool {
        self.left.load(Relaxed) != self.whole && (self.fresh..LATER).contains(&index)
    }

    /// Whether an operation that needs a turn can keep its index. The first of
    /// them has the turns follow the indexes of the engine. One that comes before
    /// it, but took longer, has an object that no turn has passed.
    pub fn keeps(&self, index: u64, row: impl Fn(u64) -> u64) -> bool {
        // Otherwise each operation has asked for a turn from the beginning.
        self.fresh > 0 && {
            let since = *self.since.get_or_init(|| {
                (self.turn.0).store(self.first + index % self.all, Relaxed);
                index
            });
            index < since && !self.has(row(index))
        }
    }

    /// How many are gone, of how many, if there are any.
    pub fn lost(&self) -> Option<(u64, u64)> {
        let lost = self.all - self.left.load(Relaxed);
        (lost > 0).then_some((lost, self.all))
    }

    /// Tells once nothing is left.
    pub fn watch(&self) -> watch::Receiver<bool> {
        self.over.subscribe()
    }

    /// The next turn, also if its row is gone.
    pub fn draw(&self) -> u64 {
        self.turn.0.fetch_add(1, Relaxed)
    }

    /// The next turn whose row is not gone, if one of the next few will do.
    pub fn soon(&self, row: impl Fn(u64) -> u64) -> Option<u64> {
        (0..16)
            .map(|_| self.draw())
            .find(|turn| !self.has(row(*turn)))
    }

    /// The next turn whose row is not gone.
    pub async fn next(&self, row: impl Fn(u64) -> u64) -> Option<u64> {
        let mut skipped = 0u64;
        while !self.is_over() {
            let turn = self.draw();
            if !self.has(row(turn)) {
                return Some(turn);
            }
            skipped += 1;
            if skipped.is_multiple_of(1024) {
                // The other lanes have to answer in between.
                yield_now().await;
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn what_is_gone_is_left_out_until_nothing_is_left() {
        let gone = Gone::new(70);
        let row = |index| index % 70;
        for lost in (0..70).filter(|row| ![3, 69].contains(row)) {
            gone.add(lost);
            gone.add(lost);
        }
        for next in [3, 69, 73] {
            assert_eq!(gone.next(row).await, Some(next));
        }
        // None of the next few will do.
        assert_eq!(gone.soon(row), None);
        assert_eq!(gone.next(row).await, Some(139));
        gone.add(3);
        assert_eq!(gone.next(row).await, Some(209));
        gone.add(69);
        assert!(gone.is_over() && *gone.watch().borrow());
        assert_eq!(gone.lost(), Some((70, 70)));
        assert_eq!(gone.next(row).await, None);
    }

    #[tokio::test]
    async fn the_first_row_has_the_first_turn() {
        for rows in [1, 3, 64, 1000] {
            let gone = Gone::counted(rows);
            for row in 0..rows {
                let turn = gone.draw();
                assert!(turn % rows == row && !gone.comes_again(turn) && turn >= LATER);
            }
            assert!(gone.comes_again(gone.draw()));
        }
    }

    #[tokio::test]
    async fn turns_come_after_all_indexes_of_an_engine() {
        let gone = Gone::later(3);
        let row = |index| index % 3;
        assert!(!gone.replaces(7) && gone.lost().is_none());
        gone.add(row(7));
        assert!(gone.replaces(8));
        let mut before = 8;
        for index in 8..12 {
            assert!(!gone.keeps(index, row));
            let turn = gone.soon(row).unwrap();
            assert!(turn > before && row(turn) != 1 && !gone.replaces(turn));
            // They go on with the last of the three.
            assert_eq!(row(turn), [2, 0][index as usize % 2]);
            before = turn;
        }
    }

    #[test]
    fn who_comes_late_has_the_object_of_its_index() {
        let gone = Gone::later(6);
        let row = |index| index % 6;
        gone.add(2);
        assert!(!gone.keeps(9, row));
        assert_eq!(gone.soon(row).map(row), Some(3));
        // These were given out before the other one.
        assert!(gone.keeps(6, row) && gone.keeps(7, row) && !gone.keeps(8, row));
        assert_eq!(gone.soon(row).map(row), Some(4));
        gone.add(1);
        assert!(!gone.keeps(7, row) && !gone.keeps(10, row));
    }

    #[test]
    fn each_object_has_its_first_turn() {
        let gone = Gone::later(5);
        gone.add(1);
        assert!((0..5).all(|index| !gone.replaces(index)) && gone.replaces(5));
        // Another look at a turn gives the same one.
        let gone = Gone::counted(5);
        assert!((0..9).all(|index| gone.replaces(index)));
        for row in 0..5 {
            let turn = gone.soon(|turn| turn % 5).unwrap();
            assert!(turn % 5 == row && !gone.replaces(turn) && !gone.keeps(row, |turn| turn % 5));
        }
    }
}
