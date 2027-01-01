//! Names that objects get while a step works on them. In a bucket with
//! versions, each answer about an object can name one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const PARTS: usize = 64;

/// The names of all objects that have got one, by their rows.
struct Names([Mutex<HashMap<u64, Box<str>>>; PARTS]);

/// Which of these names a view of the objects has.
#[derive(Clone, Copy, PartialEq)]
enum Role {
    /// Each object has its first name here, as this is where it is created.
    Creator,
    /// Later operations need the names as well.
    Passing,
    Last,
}

#[derive(Clone)]
pub(crate) struct Renamed {
    names: Arc<Names>,
    role: Role,
}

impl Renamed {
    pub fn new() -> Self {
        let parts = std::array::from_fn(|_| Mutex::default());
        Self {
            names: Arc::new(Names(parts)),
            role: Role::Passing,
        }
    }

    pub fn creator(mut self) -> Self {
        self.role = Role::Creator;
        self
    }

    /// The view uses each object only once, and there is none after it.
    pub fn end(&mut self) {
        if self.role == Role::Passing {
            self.role = Role::Last;
        }
    }

    pub fn is_last(&self) -> bool {
        self.role == Role::Last
    }

    fn part(&self, row: u64) -> &Mutex<HashMap<u64, Box<str>>> {
        &self.names.0[row as usize % PARTS]
    }

    pub fn set(&self, row: u64, name: &str) {
        let mut part = self.part(row).lock().unwrap();
        match part.get_mut(&row) {
            Some(known) if **known == *name => {}
            Some(known) => *known = name.into(),
            None => drop(part.insert(row, name.into())),
        }
    }

    /// Replace `name` by that of the object if this view has another one.
    pub fn apply(&self, row: u64, name: &mut String) {
        if self.role != Role::Creator {
            self.current(row, name, self.is_last());
        }
    }

    /// The same for the name that any view has. If this is the `last` time,
    /// it is no longer kept.
    pub fn current(&self, row: u64, name: &mut String, last: bool) {
        let mut part = self.part(row).lock().unwrap();
        let mut replace = |own: &str| {
            name.clear();
            name.push_str(own);
        };
        if last {
            part.remove(&row).iter().for_each(|own| replace(own));
        } else {
            part.get(&row).into_iter().for_each(|own| replace(own));
        }
    }
}
