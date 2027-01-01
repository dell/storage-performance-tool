//! Whether a bucket keeps the versions of its objects. A step that works with
//! versions asks for it, and has a bucket do so that never did.
use super::{Cause, Errand, REQUEST, within};
use crate::artifacts::Note;
use serde::{Deserialize, Serialize};
use spt_core::redaction::is_disruptive;
use spt_driver_s3::Versioning;

/// How much of an unknown status a notice has.
const QUOTED: usize = 64;

/// What the step has found or done. As in v5, it goes on in any case.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum State {
    Enabled,
    /// By this step.
    Started,
    Suspended,
    Other(String),
    /// Without a cause, nobody can read the answer.
    Unread(Option<Cause>),
    Unchanged(Cause),
}

impl State {
    pub async fn settle(errand: &mut Errand<'_>, path: &str) -> Result<Self, String> {
        errand.go_on()?;
        Ok(match within(errand.client.versioning(path)).await {
            Ok(Versioning::Enabled) => Self::Enabled,
            Ok(Versioning::Suspended) => Self::Suspended,
            Ok(Versioning::Other(status)) => Self::Other(quoted(&status)),
            Ok(Versioning::Unreadable) => Self::Unread(None),
            Err(cause) => Self::Unread(Some(cause)),
            Ok(Versioning::Never) => {
                errand.go_on()?;
                match within(errand.client.enable_versioning(path)).await {
                    Ok(()) => Self::Started,
                    Err(cause) => Self::Unchanged(cause),
                }
            }
        })
    }

    /// Whether a log can have this, which may come from another engine.
    pub fn is_safe(&self) -> bool {
        match self {
            Self::Other(status) => {
                status.chars().count() <= QUOTED + 3 && !status.contains(is_disruptive)
            }
            _ => true,
        }
    }

    /// What to say of it. A change is a warning as well, which more logs have.
    pub fn note(&self, bucket: &str) -> Note {
        const LEFT: &str = "SPT left it alone, and the run goes on un-versioned";
        let warn = |text: String| ("WARN", format!("bucket {bucket}: {text}"));
        let failed = |method: &str, cause: &Cause| match cause {
            Cause::Http(status) => format!("{method} ?versioning returned {status}"),
            Cause::Late => format!(
                "{method} ?versioning timed out after {} ms",
                REQUEST.as_millis()
            ),
            Cause::Unreachable => "the connection failed".into(),
        };
        match self {
            Self::Enabled => (
                "INFO",
                format!("bucket {bucket}: versioning is already enabled"),
            ),
            Self::Started => {
                warn("versioning enabled by this run (the bucket had never been versioned)".into())
            }
            Self::Suspended => warn(format!("versioning is suspended; {LEFT}")),
            Self::Other(status) => warn(format!(
                "the versioning status \"{status}\" is neither Enabled nor Suspended; {LEFT}"
            )),
            Self::Unread(cause) => {
                let cause = match cause {
                    Some(cause) => failed("GET", cause),
                    None => "GET ?versioning returned a body that is not a VersioningConfiguration SPT can read".into(),
                };
                warn(format!(
                    "could not read the versioning state ({cause}); SPT sent no request to enable it, and the run goes on un-versioned"
                ))
            }
            Self::Unchanged(cause) => warn(format!(
                "could not enable versioning ({}); the run goes on un-versioned",
                failed("PUT", cause)
            )),
        }
    }
}

/// A status on one line, which is not too long.
fn quoted(status: &str) -> String {
    let status = status.replace(is_disruptive, " ");
    let words: Vec<_> = status.split_whitespace().collect();
    let line = words.join(" ");
    match line.char_indices().nth(QUOTED) {
        Some((end, _)) => format!("{}...", &line[..end]),
        None => line,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_status_fits_on_a_line() {
        for (status, line) in [
            ("Off", "Off".to_owned()),
            (" a \n\u{2028}\u{1b}b  c\u{202e}", "a b c".into()),
            (&"é".repeat(64), "é".repeat(64)),
            (&"é".repeat(65), "é".repeat(64) + "..."),
        ] {
            assert_eq!(quoted(status), line);
            assert!(State::Other(line).is_safe());
        }
        assert!(!State::Other("é".repeat(68)).is_safe());
        assert!(!State::Other("a\nb".into()).is_safe());
    }
}
