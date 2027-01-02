/// Why a step closed admission. The engine decides it, worker evidence names
/// it, and the controller refuses any name that is not listed here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    Exhausted,
    Deadline,
    /// The scenario did not want to wait any longer.
    Script,
    ByteLimit,
    NoByteProgress,
    FailureLimit,
    Cancelled,
    Error,
}

impl Stop {
    pub const ALL: [Self; 8] = [
        Self::Exhausted,
        Self::Deadline,
        Self::Script,
        Self::ByteLimit,
        Self::NoByteProgress,
        Self::FailureLimit,
        Self::Cancelled,
        Self::Error,
    ];

    /// The name in `custody.json`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Exhausted => "Exhausted",
            Self::Deadline => "Deadline",
            Self::Script => "Script",
            Self::ByteLimit => "ByteLimit",
            Self::NoByteProgress => "NoByteProgress",
            Self::FailureLimit => "FailureLimit",
            Self::Cancelled => "Cancelled",
            Self::Error => "Error",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|stop| stop.name() == name)
    }

    /// The cause of the closing cut in the steady-state results.
    pub fn cause(self) -> &'static str {
        match self {
            Self::Exhausted => "exhausted",
            Self::Deadline => "time",
            Self::Script => "script",
            Self::ByteLimit => "size",
            Self::NoByteProgress => "no-byte-progress",
            Self::FailureLimit => "failure-limit",
            Self::Cancelled => "cancelled",
            Self::Error => "error",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_name_and_cause_is_distinct_and_names_round_trip() {
        for (i, stop) in Stop::ALL.into_iter().enumerate() {
            assert_eq!(Stop::from_name(stop.name()), Some(stop));
            assert_eq!(format!("{stop:?}"), stop.name());
            for other in &Stop::ALL[..i] {
                assert_ne!(other.cause(), stop.cause());
            }
        }
        for other in ["", "Idle", "Mixed", "exhausted"] {
            assert_eq!(Stop::from_name(other), None);
        }
    }
}
