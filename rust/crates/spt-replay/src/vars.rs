//! The variables of an archived run, with the storage and workers of today.
use crate::{HOME, Notes, Target, archive::Launch};
use regex_lite::{Captures, Regex};
use std::{collections::BTreeMap, sync::LazyLock};

static VARIABLE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\$(?:\{([A-Za-z_][A-Za-z0-9_]*)\}|([A-Za-z_][A-Za-z0-9_]*))")
        .expect("a valid pattern")
});

/// What stands for the value of a credential.
const SECRET: &str = "<archived credential ";

pub(crate) fn secret(name: &str) -> String {
    format!("{SECRET}{name}>")
}

pub(crate) fn has_secret(text: &str) -> bool {
    text.contains(SECRET)
}

pub(crate) fn is_name(text: &str) -> bool {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    !text.is_empty() && text.chars().all(word) && !text.starts_with(|c: char| c.is_ascii_digit())
}

/// Whether a variable of this name has a credential, as far as names tell.
pub(crate) fn is_secret_name(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    let has = |part: &str| {
        name.split(|c: char| !c.is_ascii_alphanumeric())
            .any(|one| one == part)
    };
    matches!(&*name, "key" | "user_id" | "auth")
        || ["secret", "password", "token", "accesskey"]
            .iter()
            .any(|part| name.contains(part))
        || has("key") && ["access", "api", "auth", "s3"].into_iter().any(has)
}

fn name<'a>(found: &Captures<'a>) -> &'a str {
    let name = found.get(1).or(found.get(2));
    name.map_or("", |name| name.as_str())
}

/// Put in the values of the variables, or nothing for those without one.
pub(crate) fn expand(text: &str, value: impl Fn(&str) -> Option<String>) -> String {
    let value = |found: &Captures| value(name(found)).unwrap_or_default();
    VARIABLE.replace_all(text, value).into_owned()
}

pub(crate) struct Variables(pub BTreeMap<String, String>);

impl Variables {
    pub(crate) fn new(launch: &Launch, target: &Target, bucket: &str, notes: &mut Notes) -> Self {
        let mut all = launch.exports.clone();
        let endpoints: Vec<_> = target.endpoints.iter().map(|one| host(one)).collect();
        rebind(&mut all, "DATA_NODE", &endpoints, "local endpoint", notes);
        rebind(&mut all, "CLIENT", &target.hosts, "local test host", notes);
        if !endpoints.is_empty() {
            all.insert("ALL_NODES".into(), endpoints.join(","));
        }
        if !bucket.is_empty() {
            all.insert("BUCKET".into(), bucket.into());
        }
        all.insert("MONGOOSE_DIR".into(), HOME.into());
        Self(all)
    }

    pub(crate) fn expand(&self, text: &str) -> String {
        expand(text, |name| self.0.get(name).cloned())
    }

    /// The same, but unknown variables stay.
    pub(crate) fn expand_known(&self, text: &str) -> String {
        let value = |found: &Captures| {
            let value = self.0.get(name(found)).cloned();
            value.unwrap_or_else(|| found[0].to_owned())
        };
        VARIABLE.replace_all(text, value).into_owned()
    }

    /// The first variable of a text that has no value.
    pub(crate) fn missing<'a>(&self, text: &'a str) -> Option<&'a str> {
        let known = |name: &str| self.0.get(name).is_some_and(|text| !text.trim().is_empty());
        let names = VARIABLE.captures_iter(text).map(|found| name(&found));
        names.into_iter().find(|name| !known(name))
    }
}

/// The name of the host in an endpoint.
fn host(endpoint: &str) -> String {
    let rest = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, rest)| rest);
    let rest = rest.split('/').next().unwrap_or(rest);
    if let Some((name, _)) = rest.strip_prefix('[').and_then(|rest| rest.split_once(']')) {
        return name.to_owned();
    }
    rest.split(':').next().unwrap_or(rest).to_owned()
}

/// Give NAME, NAME_2 and so on the values of today, again and again if the
/// archive has more of them, and NAMEs all of them.
fn rebind(
    all: &mut BTreeMap<String, String>,
    name: &str,
    values: &[String],
    what: &str,
    notes: &mut Notes,
) {
    let Some(first) = values.first() else { return };
    let number = |key: &String| key.strip_prefix(name)?.strip_prefix('_')?.parse().ok();
    let last: usize = all.keys().filter_map(number).max().unwrap_or(1);
    // Nobody has so many, and each of them gets a value.
    let last = last.min(10_000);
    for i in 2..=last.max(values.len()) {
        all.insert(
            format!("{name}_{i}"),
            values[(i - 1) % values.len()].clone(),
        );
    }
    all.insert(name.into(), first.clone());
    all.insert(format!("{name}S"), values.join(","));
    if last > values.len() {
        notes.warn(format!(
            "archived scenario references {name}_{last} but only {} {what} value(s) are configured; \
             replay reused local values deterministically",
            values.len()
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosts_are_those_of_today() {
        let exports = [
            ("DATA_NODE_3", "old"),
            ("DATA_NODES", "old"),
            ("CLIENT", "old"),
            ("N", " "),
        ];
        let launch = Launch {
            exports: exports.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
            ..Launch::default()
        };
        let target = Target {
            endpoints: vec![
                "http://192.0.2.1:9000".into(),
                "https://[2001:db8::1]:1/".into(),
            ],
            hosts: vec!["w1".into()],
            ..Target::default()
        };
        let mut notes = Notes::default();
        let vars = Variables::new(&launch, &target, "b", &mut notes);
        assert_eq!(
            vars.expand(
                "$DATA_NODE ${DATA_NODE_2} $DATA_NODE_3 $DATA_NODES $CLIENT${CLIENTS}$X $1 $BUCKET"
            ),
            "192.0.2.1 2001:db8::1 192.0.2.1 192.0.2.1,2001:db8::1 w1w1 $1 b"
        );
        assert_eq!(vars.expand_known("${X}-${BUCKET}"), "${X}-b");
        assert_eq!(
            (vars.missing("$BUCKET$N"), vars.missing("$BUCKET")),
            (Some("N"), None)
        );
        assert_eq!(notes.0.len(), 1);
    }

    #[test]
    fn credentials_are_known_by_name() {
        for name in [
            "KEY",
            "S3_ACCESS_KEY",
            "s3_key",
            "MY_SECRET",
            "AWS_SESSION_TOKEN",
            "accessKeyId",
        ] {
            assert!(is_secret_name(name), "{name}");
        }
        for name in ["KEYS", "KEY_PREFIX", "AUTHOR", "BUCKET"] {
            assert!(!is_secret_name(name), "{name}");
        }
    }
}
