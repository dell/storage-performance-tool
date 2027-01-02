//! What a step learns about its objects while it works on them. In a bucket with
//! versions, each answer about an object can name one, and a file can have
//! another size than that of its list.

use crate::State;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const PARTS: usize = 64;

/// The latest value of each object that has one, by their rows, and the operation
/// that gave it.
struct Known<T>([Part<T>; PARTS]);

type Part<T> = Mutex<HashMap<u64, (Giver, T)>>;

/// The place of a load among those of the step, and the index of its
/// operation. A load only gets an object that the one before it is done with.
type Giver = (usize, u64);

/// The version is empty for a new object whose answer did not name any.
pub(crate) type Versions = Latest<String>;
pub(crate) type Sizes = Latest<usize>;
pub(crate) type States = Latest<State>;

/// What one load of a step knows of them.
pub(crate) struct Latest<T> {
    known: Arc<Known<T>>,
    place: usize,
    /// It uses each object only once, and there is no load after it.
    last: bool,
}

impl<T> Latest<T> {
    pub fn new() -> Self {
        let parts = std::array::from_fn(|_| Mutex::default());
        Self {
            known: Arc::new(Known(parts)),
            place: 0,
            last: false,
        }
    }

    /// For the load at this place.
    pub fn at(&self, place: usize) -> Self {
        Self {
            known: self.known.clone(),
            place,
            last: self.last,
        }
    }

    pub fn end(&mut self) {
        self.last = true;
    }

    fn part(&self, row: u64) -> &Part<T> {
        &self.known.0[row as usize % PARTS]
    }

    /// Operations on the same object can end in another order than that of
    /// their indices. The last one counts.
    pub fn set<V>(&self, index: u64, row: u64, value: V)
    where
        T: PartialEq<V> + From<V>,
    {
        if self.last {
            return;
        }
        let giver = (self.place, index);
        let mut part = self.part(row).lock().unwrap();
        match part.get_mut(&row) {
            Some((last, _)) if *last > giver => {}
            Some((last, known)) if *known == value => *last = giver,
            Some(known) => *known = (giver, value.into()),
            None => drop(part.insert(row, (giver, value.into()))),
        }
    }

    /// Keep what `change` makes of the value of the object, or of `first` if it has
    /// none. In which order operations end does not matter.
    pub fn change(&self, row: u64, first: T, change: impl FnOnce(T) -> T) -> T
    where
        T: Copy,
    {
        let mut part = self.part(row).lock().unwrap();
        let (_, value) = part.entry(row).or_insert(((self.place, 0), first));
        *value = change(*value);
        *value
    }

    /// Have somebody `take` the value of the object, which has the one that this
    /// can `make` if there was none.
    pub fn get<E>(
        &self,
        row: u64,
        make: impl FnOnce() -> Result<T, E>,
        take: impl FnOnce(&T),
    ) -> Result<(), E> {
        use std::collections::hash_map::Entry::{Occupied, Vacant};
        let mut part = self.part(row).lock().unwrap();
        let (_, value) = match part.entry(row) {
            Occupied(entry) => entry.into_mut(),
            Vacant(entry) => entry.insert(((self.place, 0), make()?)),
        };
        take(value);
        Ok(())
    }

    /// Nobody uses this object any more.
    pub fn forget(&self, row: u64) {
        self.part(row).lock().unwrap().remove(&row);
    }

    /// Have somebody `take` the value of the object if it has one. If this is the
    /// `last` time, it is no longer kept.
    pub fn find(&self, row: u64, last: bool, take: impl FnOnce(&T)) {
        let mut part = self.part(row).lock().unwrap();
        if last || self.last {
            if let Some((_, known)) = part.remove(&row) {
                take(&known);
            }
        } else if let Some((_, known)) = part.get(&row) {
            take(known);
        }
    }
}
