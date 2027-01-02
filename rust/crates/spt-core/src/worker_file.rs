/// Result files retained separately for each admitted worker. Only names
/// produced by this list may be retrieved through the REST log directory.
#[derive(Clone, Copy)]
pub enum WorkerFile {
    Custody,
    Lifecycle,
    EventLoops,
    NicPaths,
    Errors,
    Messages,
    Total,
    Steady,
    Periodic,
    Result,
    IntegrityFailures,
    IntegrityPerformance,
    RangeRead,
    Multipart,
    MultipartLifecycle,
    Tables,
    OpTrace,
    Timing,
}

impl WorkerFile {
    fn parts(self) -> (&'static str, &'static str) {
        match self {
            Self::Custody => ("custody", "json"),
            Self::Lifecycle => ("operation.lifecycle", "csv"),
            Self::NicPaths => ("nic.paths", "csv"),
            Self::EventLoops => ("event.loops", "json"),
            Self::Errors => ("errors", "log"),
            Self::Messages => ("messages", "log"),
            Self::Total => ("metrics.total", "csv"),
            Self::Steady => ("metrics.steady.total", "csv"),
            Self::Periodic => ("metrics", "csv"),
            Self::Result => ("result", "xml"),
            Self::IntegrityFailures => ("integrity.failures", "csv"),
            Self::IntegrityPerformance => ("integrity.performance", "csv"),
            Self::RangeRead => ("range.read", "csv"),
            Self::Multipart => ("parts.upload", "csv"),
            Self::MultipartLifecycle => ("multipart.lifecycle", "csv"),
            Self::Tables => ("tables.metrics", "log"),
            Self::OpTrace => ("op.trace", "csv"),
            Self::Timing => ("timing.metrics", "log"),
        }
    }

    pub fn name(self, index: usize) -> String {
        let (stem, ext) = self.parts();
        format!("{stem}.node-{index:03}.{ext}")
    }

    /// Reconstruct the canonical name, including the minimum three digits.
    pub fn registered(name: &str) -> Option<String> {
        let (stem, suffix) = name.split_once(".node-")?;
        let (digits, ext) = suffix.split_once('.')?;
        let index = digits.parse().ok()?;
        let kind = [
            Self::Custody,
            Self::Lifecycle,
            Self::EventLoops,
            Self::NicPaths,
            Self::Errors,
            Self::Messages,
            Self::Total,
            Self::Steady,
            Self::Periodic,
            Self::Result,
            Self::IntegrityFailures,
            Self::IntegrityPerformance,
            Self::RangeRead,
            Self::Multipart,
            Self::MultipartLifecycle,
            Self::Tables,
            Self::OpTrace,
            Self::Timing,
        ]
        .into_iter()
        .find(|kind| kind.parts() == (stem, ext))?;
        let canonical = kind.name(index);
        (name == canonical).then_some(canonical)
    }
}
