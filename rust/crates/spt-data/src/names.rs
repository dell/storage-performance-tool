//! The versions that objects get while a step works on them. In a bucket with
//! versions, each answer about an object can name one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const PARTS: usize = 64;

/// The version of every object that has got one, by their rows, and the index
/// of the operation that gave it. It is empty for a new object whose answer did
/// not name any.
struct Known([Part; PARTS]);

type Part = Mutex<HashMap<u64, (u64, Box<str>)>>;

/// What one load of a step knows of them.
#[derive(Clone)]
pub(crate) struct Versions {
    known: Arc<Known>,
    /// It uses each object only once, and there is no load after it.
    last: bool,
}

impl Versions {
    pub fn new() -> Self {
        let parts = std::array::from_fn(|_| Mutex::default());
        Self {
            known: Arc::new(Known(parts)),
            last: false,
        }
    }

    pub fn end(&mut self) {
        self.last = true;
    }

    fn part(&self, row: u64) -> &Part {
        &self.known.0[row as usize % PARTS]
    }

    /// Operations on the same object can end in another order than that of
    /// their indices. The last one counts.
    pub fn set(&self, index: u64, row: u64, version: &str) {
        if self.last {
            return;
        }
        let mut part = self.part(row).lock().unwrap();
        match part.get_mut(&row) {
            Some((last, _)) if *last > index => {}
            Some((last, known)) if **known == *version => *last = index,
            Some(known) => *known = (index, version.into()),
            None => drop(part.insert(row, (index, version.into()))),
        }
    }

    /// Replace `version` by that of the object if it has got another one. If
    /// this is the `last` time, it is no longer kept.
    pub fn find(&self, row: u64, version: &mut String, last: bool) {
        let mut part = self.part(row).lock().unwrap();
        let mut replace = |known: &str| {
            version.clear();
            version.push_str(known);
        };
        if last || self.last {
            part.remove(&row)
                .iter()
                .for_each(|(_, known)| replace(known));
        } else if let Some((_, known)) = part.get(&row) {
            replace(known);
        }
    }
}
