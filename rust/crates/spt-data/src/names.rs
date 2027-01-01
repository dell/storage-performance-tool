//! The versions that objects get while a step works on them. In a bucket with
//! versions, each answer about an object can name one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const PARTS: usize = 64;

/// The last version of every object that has got one, by their rows. It is
/// empty for a new object whose answer did not name any.
struct Known([Mutex<HashMap<u64, Box<str>>>; PARTS]);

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

    fn part(&self, row: u64) -> &Mutex<HashMap<u64, Box<str>>> {
        &self.known.0[row as usize % PARTS]
    }

    pub fn set(&self, row: u64, version: &str) {
        if self.last {
            return;
        }
        let mut part = self.part(row).lock().unwrap();
        match part.get_mut(&row) {
            Some(known) if **known == *version => {}
            Some(known) => *known = version.into(),
            None => drop(part.insert(row, version.into())),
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
            part.remove(&row).iter().for_each(|known| replace(known));
        } else {
            part.get(&row).into_iter().for_each(|known| replace(known));
        }
    }
}
