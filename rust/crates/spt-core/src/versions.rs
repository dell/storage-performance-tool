//! How item lists and the steps of S3 with versions name one version of an
//! object, `key~version`, as in v5.

/// An object and its version, which is empty if the name has none.
pub fn split(name: &str) -> (&str, &str) {
    match name.rsplit_once('~') {
        Some((object, version))
            if !version.is_empty()
                && !version.contains('/')
                && !(object.is_empty() || object.ends_with('/')) =>
        {
            (object, version)
        }
        _ => (name, ""),
    }
}

/// Name another version of the object.
pub fn replace(name: &mut String, version: &str) {
    name.truncate(split(name).0.len());
    add(name, version);
}

/// Name a version of an object whose own name can have the same form.
pub fn add(name: &mut String, version: &str) {
    name.push('~');
    name.push_str(version);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_can_end_with_a_version() {
        for (name, parts) in [
            ("/b/k~v", ("/b/k", "v")),
            ("/b/k~1~v.2", ("/b/k~1", "v.2")),
            ("/b/k", ("/b/k", "")),
            ("/b/k~", ("/b/k~", "")),
            ("/b/k~/x", ("/b/k~/x", "")),
            ("/b/~v", ("/b/~v", "")),
            ("~v", ("~v", "")),
            ("", ("", "")),
        ] {
            assert_eq!(split(name), parts);
        }
        let mut name = "/b/k~1".to_owned();
        add(&mut name, "v1");
        replace(&mut name, "v2");
        assert_eq!(name, "/b/k~1~v2");
        let mut name = "/b/k".to_owned();
        replace(&mut name, "v");
        assert_eq!(name, "/b/k~v");
    }
}
