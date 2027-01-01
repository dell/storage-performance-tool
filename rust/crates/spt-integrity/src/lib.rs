//! Files and object metadata that prove what was written and verified.
//! Java, Go and native SPT must produce and accept exactly the same bytes.
mod completion;
mod csv;
mod manifest;
pub mod metadata;
pub mod publish;
mod saved;
pub mod tables;

pub use completion::{Completion, Counts, Producer};
pub use csv::{Fields, Reader, record_length, write_record};
pub use manifest::{
    Evidence, HEADER, Manifest, Proven, Record, Sealed, Writer, scan, select, sort, subtract,
    validate,
};

pub use saved::Items;

/// The digest name in manifests, metadata and evidence files.
pub const ALGORITHM: &str = "sha256";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}: {1}")]
    Io(&'static str, #[source] std::io::Error),
    #[error("{0}")]
    Invalid(String),
    /// One object identity was given with two sizes.
    #[error("manifest identity {:?} has conflicting sizes", (&.0.bucket, &.0.key, &.0.version))]
    ConflictingSizes(Box<Record>),
    #[error("cancelled")]
    Cancelled,
}

impl Error {
    fn invalid(reason: impl Into<String>) -> Self {
        Self::Invalid(reason.into())
    }
}

/// Attach what was being done to an I/O error.
trait Context<T> {
    fn context(self, doing: &'static str) -> Result<T, Error>;
}

impl<T> Context<T> for std::io::Result<T> {
    fn context(self, doing: &'static str) -> Result<T, Error> {
        self.map_err(|e| Error::Io(doing, e))
    }
}
