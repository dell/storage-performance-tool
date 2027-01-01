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
    /// Nobody waited for the answer to the request to keep the versions.
    Asked,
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
    /// None if the bucket never had versions, and the step can change that.
    pub async fn find(errand: &mut Errand<'_>, path: &str) -> Result<Option<Self>, String> {
        errand.go_on()?;
        let state = match within(errand.client.versioning(path)).await {
            Ok(Versioning::Enabled) => Self::Enabled,
            Ok(Versioning::Suspended) => Self::Suspended,
            Ok(Versioning::Other(status)) => Self::Other(quoted(&status)),
            Ok(Versioning::Unreadable) => Self::Unread(None),
            Err(cause) => Self::Unread(Some(cause)),
            Ok(Versioning::Never) => {
                errand.go_on()?;
                return Ok(None);
            }
        };
        Ok(Some(state))
    }

    pub async fn change(errand: &mut Errand<'_>, path: &str) -> Self {
        match within(errand.client.enable_versioning(path)).await {
            Ok(()) => Self::Started,
            Err(cause) => Self::Unchanged(cause),
        }
    }

    /// Take what another worker says of the same bucket if it knows more, or
    /// has done more. They ask at the same time.
    pub fn join(&mut self, other: Self) {
        let weight = |state: &Self| match state {
            Self::Unread(_) => 0,
            Self::Enabled | Self::Suspended | Self::Other(_) => 1,
            Self::Unchanged(_) => 2,
            Self::Asked => 3,
            Self::Started => 4,
        };
        match (&*self, &other) {
            // The request had its effect without the right answer.
            (Self::Enabled, Self::Unchanged(_) | Self::Asked)
            | (Self::Unchanged(_) | Self::Asked, Self::Enabled) => {
                *self = Self::Started;
            }
            _ if weight(&other) > weight(self) => *self = other,
            _ => {}
        }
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
            Self::Asked => warn(
                "the step ended before the answer to PUT ?versioning, which enables versioning (the bucket had never been versioned)".into(),
            ),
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
    fn a_change_by_any_worker_counts() {
        use State::{Asked, Enabled, Started, Suspended, Unchanged, Unread};
        let refused = || Cause::Http(403);
        for (one, other, both) in [
            (Unread(Some(refused())), Started, Started),
            (Unread(None), Suspended, Suspended),
            (Unread(None), Unread(Some(refused())), Unread(None)),
            (Unchanged(refused()), Started, Started),
            (Unchanged(refused()), Enabled, Started),
            (Unchanged(refused()), Unread(None), Unchanged(refused())),
            (Enabled, Started, Started),
            (Enabled, Enabled, Enabled),
            (Asked, Started, Started),
            (Asked, Enabled, Started),
            (Asked, Unchanged(refused()), Asked),
        ] {
            let mut state = one.clone();
            state.join(other.clone());
            assert_eq!(state, both, "{one:?} {other:?}");
            if one != other && weightless(&one, &other) {
                continue;
            }
            let mut state = other;
            state.join(one);
            assert_eq!(state, both);
        }
    }

    /// Of two that know nothing, the first one stays.
    fn weightless(one: &State, other: &State) -> bool {
        matches!((one, other), (State::Unread(_), State::Unread(_)))
    }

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
