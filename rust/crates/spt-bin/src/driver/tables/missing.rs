//! A build without the driver refuses its steps.
use super::*;
use crate::driver::Step;
use spt_engine::{Limits, Report};
use std::sync::{Arc, atomic::AtomicBool};

pub(crate) enum Tables {}

impl Tables {
    pub fn open(_: &Value) -> Result<Option<Arc<Self>>, String> {
        Ok(None)
    }

    pub fn ready(&self) -> Result<(), String> {
        match *self {}
    }

    pub fn introduction(&self) -> Vec<Note> {
        match *self {}
    }

    pub fn summary(&self) -> Vec<Note> {
        match *self {}
    }

    pub fn tls_evidence(&self) -> Vec<String> {
        match *self {}
    }

    pub fn first_error(&self) -> Option<String> {
        match *self {}
    }

    pub fn leave(&self, _: &Path) -> io::Result<()> {
        match *self {}
    }
}

pub(crate) fn run(
    _: &Arc<Step>,
    tables: &Arc<Tables>,
    _: Limits,
    _: &AtomicBool,
) -> Result<Report, String> {
    match **tables {}
}

/// What all workers of a step did.
#[derive(Default)]
pub(crate) struct Merged {}

impl Merged {
    pub fn add(&mut self, _: &Path, _: usize, _: fs::File) -> io::Result<()> {
        Err(io::Error::other("unknown metrics of tables"))
    }

    pub fn leave(&self, _: &Path) -> io::Result<()> {
        Ok(())
    }
}
