//! What a load that repeats its objects leaves out. As in v5, it does not
//! repeat those on which an operation has failed, and ends without any other.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use tokio::{sync::watch, task::yield_now};

/// Turns begin after this if the indexes of the engine come before them, so
/// that the later one of two operations on an object always has the higher
/// number.
const LATER: u64 = 1 << 62;

/// All lanes write this, and only after a failure.
#[repr(align(128))]
struct Turn(AtomicU64);

pub(crate) struct Gone {
    rows: Box<[AtomicU64]>,
    all: u64,
    /// How many have to be left for operations that take the indexes of the
    /// engine. More than there are if each has to ask for its turn.
    whole: u64,
    left: AtomicU64,
    /// None is left.
    over: watch::Sender<bool>,
    /// The first turn, which is that of the first row.
    first: u64,
    turn: Turn,
}

impl Gone {
    /// For a load whose lanes ask for each turn.
    pub fn new(rows: u64) -> Self {
        Self {
            rows: (0..rows.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
            all: rows,
            whole: u64::MAX,
            left: AtomicU64::new(rows),
            over: watch::Sender::new(false),
            first: 0,
            turn: Turn(AtomicU64::new(0)),
        }
    }

    /// For one that takes the indexes of the engine until something is gone.
    pub fn later(rows: u64) -> Self {
        Self {
            whole: rows,
            ..Self::counted(rows)
        }
    }

    /// For one that has to know whether an object comes again.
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
        self.left.load(Relaxed) != self.whole && index < LATER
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

    /// The next turn whose row is not gone.
    pub async fn next(&self, row: impl Fn(u64) -> u64) -> Option<u64> {
        let mut skipped = 0u32;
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
        for next in [3, 69, 73, 139] {
            assert_eq!(gone.next(row).await, Some(next));
        }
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
        for _ in 0..4 {
            let turn = gone.next(row).await.unwrap();
            assert!(turn > before && row(turn) != 1 && !gone.replaces(turn));
            before = turn;
        }
    }
}
