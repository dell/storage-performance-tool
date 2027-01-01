//! The versions of objects. As in v5, item lists have them at the end of the
//! names, `/bucket/key~version`. Everywhere else they are on their own.

use serde_json::Value;

/// How S3 calls the version of an object that got none.
const NONE: &str = "null";

/// Whether the requests of a step name versions, and its answers can.
pub fn are_used(settings: &Value) -> bool {
    let storage = &settings["storage"];
    crate::uses_s3(settings)
        && (storage["object"]["versioning"] == true
            // As Mongoose called it.
            || storage["net"]["http"]["versioning"] == true)
}

/// Whether [split] finds this version again at the end of a name.
pub fn can_be_listed(version: &str) -> bool {
    !version.contains(|c: char| c.is_control() || matches!(c, '~' | '/' | ','))
}

/// The name of an object as an item list has it, with its bucket or only the
/// end of its key, and its version, which is empty if it has none there. Do
/// this before the name gets a path of the step: what is a key of its own in
/// the list must not become a version.
pub fn split(name: &str) -> (&str, &str) {
    let has_key = |path: &str| {
        let parts = path.trim_start_matches('/').split_once('/');
        match parts {
            Some((_, key)) => !key.is_empty(),
            None => !path.is_empty() && !path.starts_with('/'),
        }
    };
    match name.rsplit_once('~') {
        Some((path, version)) if !version.is_empty() && !version.contains('/') && has_key(path) => {
            (path, version)
        }
        _ => (name, ""),
    }
}

/// Have `path` name the version as well, for an item list. Nobody can take
/// the end of an object's own name for a version afterwards.
pub fn add(path: &mut String, version: &str) {
    let version = match version {
        "" if split(path).1.is_empty() => return,
        "" => NONE,
        version => version,
    };
    path.push('~');
    path.push_str(version);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_can_end_with_a_version() {
        for (name, parts) in [
            ("/b/k~v", ("/b/k", "v")),
            ("b/k~v", ("b/k", "v")),
            ("/b/k~1~v.2", ("/b/k~1", "v.2")),
            ("/b/a/~v", ("/b/a/", "v")),
            ("/b/k", ("/b/k", "")),
            ("/b/k~", ("/b/k~", "")),
            ("/b/k~/x", ("/b/k~/x", "")),
            ("/b/~v", ("/b/~v", "")),
            ("/b~v", ("/b~v", "")),
            ("b/~v", ("b/~v", "")),
            ("k~v", ("k", "v")),
            ("~v", ("~v", "")),
            ("", ("", "")),
        ] {
            assert_eq!(split(name), parts);
            let (path, version) = parts;
            let mut listed = path.to_owned();
            add(&mut listed, version);
            assert_eq!(listed, name);
        }
        for (path, version) in [("/b/k~1", ""), ("/b/k~1", "v"), ("/b/a/~1", "")] {
            let mut listed = path.to_owned();
            add(&mut listed, version);
            let found = if version.is_empty() { NONE } else { version };
            assert_eq!(split(&listed), (path, found));
        }
        for version in ["a~b", "a/b", "a,b", "a\nb"] {
            assert!(!can_be_listed(version));
        }
        assert!(can_be_listed("") && can_be_listed("3/L4".replace('/', "_").as_str()));
    }
}
