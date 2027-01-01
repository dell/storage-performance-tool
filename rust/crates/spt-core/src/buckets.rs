//! The target buckets that a step spreads its new objects over.
use std::borrow::Cow;

/// The most buckets that a set can have.
pub const MOST: usize = 1000;

/// What an expression begins with.
const MARKERS: [&str; 3] = ["${", "#{", "%{"];

/// What has a meaning in a list, a request path or an expression.
const RESERVED: [char; 8] = ['/', ',', '%', '\\', '?', '#', '{', '}'];

/// Why a listed name cannot be used as it is written. Whether the storage
/// accepts it is up to the storage.
pub fn listed_problem(name: &str) -> Option<String> {
    if name.is_empty() {
        return Some("must not be empty".into());
    }
    if matches!(name, "." | "..") {
        return Some("stands for a directory".into());
    }
    if let Some(marker) = MARKERS.iter().find(|m| name.contains(**m)) {
        return Some(format!("must not contain the expression marker {marker}"));
    }
    name.chars().find_map(|c| match c {
        c if c.is_whitespace() => Some("must not contain whitespace".into()),
        c if c.is_control() => Some("must not contain a control character".into()),
        c if RESERVED.contains(&c) => Some(format!("must not contain '{c}'")),
        _ => None,
    })
}

/// Why a generated name breaks the naming rules of AWS.
fn generated_problem(name: &str) -> Option<String> {
    let bytes = name.as_bytes();
    let plain = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let rule = if !(3..=63).contains(&bytes.len()) {
        "it must be 3 to 63 characters long"
    } else if !bytes.iter().all(|b| plain(b) || b"-.".contains(b)) {
        "it may contain only lowercase letters, digits, hyphens and periods"
    } else if !bytes.first().is_some_and(plain) || !bytes.last().is_some_and(plain) {
        "it must start and end with a lowercase letter or digit"
    } else if name.contains("..") {
        "it must not contain two adjacent periods"
    } else if name.split('.').count() == 4 && name.bytes().all(|b| b.is_ascii_digit() || b == b'.')
    {
        "it must not be formatted as an IP address"
    } else if let Some(start) = ["xn--", "sthree-", "amzn-s3-demo-"]
        .iter()
        .find(|start| name.starts_with(**start))
    {
        return Some(format!(
            "it must not start with the reserved prefix \"{start}\""
        ));
    } else {
        let end = ["-s3alias", "--ol-s3", ".mrap", "--x-s3", "--table-s3"]
            .iter()
            .find(|end| name.ends_with(**end))?;
        return Some(format!(
            "it must not end with the reserved suffix \"{end}\""
        ));
    };
    Some(rule.into())
}

/// The buckets `<base>-0` to `<base>-<count-1>`.
pub fn generated(base: &str, count: usize) -> Result<Vec<String>, String> {
    let name = |i| {
        let name = format!("{base}-{i}");
        match generated_problem(&name) {
            Some(problem) => Err(format!(
                "the generated bucket name \"{name}\" is not a valid bucket name: {problem}"
            )),
            None => Ok(name),
        }
    };
    (0..count).map(name).collect()
}

/// The bucket at the start of a path, which can lack its first slash, and what
/// follows it. As in v5, a slash in braces does not end it.
pub fn divide(path: &str) -> (&str, &str) {
    let path = path.strip_prefix('/').unwrap_or(path);
    let mut depth = 0u32;
    let end = path.bytes().position(|b| {
        match b {
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
        b == b'/' && depth == 0
    });
    path.split_at(end.unwrap_or(path.len()))
}

/// The place of a bucket that an expression did not name, as it gave `text`.
pub fn unnamed(text: &str) -> String {
    format!("%{{{text}}}")
}

/// What the expression in this place gave, if it did not name a bucket.
pub fn unnamed_text(bucket: &str) -> Option<&str> {
    bucket.strip_prefix("%{")?.strip_suffix('}')
}

/// Why a path cannot say which bucket it has, as in v5.
pub fn is_dynamic(path: &str) -> bool {
    let bucket = divide(path).0;
    MARKERS.iter().any(|marker| bucket.contains(marker))
}

/// The path with what the expression at its start gave, whatever that is.
/// Without buckets, and after the name of one, any text will do.
pub fn given(path: &str) -> Cow<'_, str> {
    let (slashes, path_only) = path.split_at(path.len() - path.trim_start_matches('/').len());
    let (bucket, rest) = divide(path_only);
    match unnamed_text(bucket) {
        Some(text) => Cow::Owned(format!("{slashes}{text}{rest}")),
        None => Cow::Borrowed(path),
    }
}

/// The buckets of a set in order, for a message.
pub fn summary(names: &[String]) -> String {
    match names {
        [first, .., last] => format!("{} ({first} ... {last})", names.len()),
        _ => names.len().to_string(),
    }
}

/// Distinct buckets in the order in which they came.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Buckets {
    names: Vec<String>,
    /// Their places by name, once there are enough to look for one.
    places: std::collections::HashMap<String, usize>,
    last: usize,
}

impl Buckets {
    /// Add `name`, unless it is already there.
    pub fn add(&mut self, name: &str) {
        // Most lists have one bucket, or many objects of one in a row.
        if self.names.get(self.last).is_some_and(|last| last == name) {
            return;
        }
        if let Some(place) = self.places.get(name) {
            self.last = *place;
            return;
        }
        self.last = self.names.len();
        self.places.insert(name.to_owned(), self.last);
        self.names.push(name.to_owned());
    }

    pub fn names(&self) -> &[String] {
        &self.names
    }

    pub fn has(&self, name: &str) -> bool {
        self.places.contains_key(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listed_names_are_used_as_written() {
        for name in ["a", "Ab_c", "x--table-s3", "ünïcode", "1.2.3.4", "a..b"] {
            assert_eq!(listed_problem(name), None, "{name}");
        }
        for (name, problem) in [
            ("", "must not be empty"),
            ("..", "stands for a directory"),
            ("a${b}", "must not contain the expression marker ${"),
            ("a/b", "must not contain '/'"),
            ("a%20b", "must not contain '%'"),
            ("a\\b", "must not contain '\\'"),
            ("a b", "must not contain whitespace"),
            ("a\u{2007}b", "must not contain whitespace"),
            ("a\u{7}b", "must not contain a control character"),
        ] {
            assert_eq!(listed_problem(name).as_deref(), Some(problem), "{name:?}");
        }
    }

    #[test]
    fn generated_names_follow_the_rules_of_aws() {
        let names = generated("ps", 12).unwrap();
        assert_eq!(names.len(), 12);
        assert_eq!((&*names[0], &*names[11]), ("ps-0", "ps-11"));
        assert_eq!(summary(&names), "12 (ps-0 ... ps-11)");
        // The longest base that 1000 buckets leave room for.
        assert!(generated(&"a".repeat(59), 1000).is_ok());
        for (base, problem) in [
            ("", "3 to 63 characters"),
            (&*"a".repeat(60), "3 to 63 characters"),
            ("Ps", "only lowercase"),
            ("-ps", "start and end"),
            ("a..b", "two adjacent periods"),
            ("xn--a", "reserved prefix \"xn--\""),
            ("sthree-a", "reserved prefix \"sthree-\""),
        ] {
            let error = generated(base, 1000).unwrap_err();
            assert!(error.contains(problem), "{base}: {error}");
        }
        for (name, problem) in [
            ("1.2.3.4", "IP address"),
            ("a-s3alias", "reserved suffix \"-s3alias\""),
            ("a.mrap", "reserved suffix \".mrap\""),
        ] {
            assert!(generated_problem(name).unwrap().contains(problem), "{name}");
        }
    }

    #[test]
    fn an_expression_can_give_something_else_than_a_bucket() {
        let marked = |text, rest: &str| format!("{}{rest}", unnamed(text));
        for (path, text) in [
            (format!("/{}", marked("x/y", "/z")), "/x/y/z"),
            (format!("//{}", marked("", "/z")), "///z"),
            (marked("x", ""), "x"),
            ("/b/%{x}".into(), "/b/%{x}"),
            (String::new(), ""),
        ] {
            assert_eq!(given(&path), text, "{path}");
        }
        for path in ["/%{x/y}/z", "a${b}", "/#{b}"] {
            assert!(is_dynamic(path), "{path}");
        }
        assert!(!is_dynamic("/b/%{x}") && !is_dynamic(""));
    }

    #[test]
    fn buckets_keep_the_order_of_their_first_objects() {
        let mut buckets = Buckets::default();
        for name in ["b", "b", "a", "b", "c", "a"] {
            buckets.add(name);
        }
        assert_eq!(buckets.names(), ["b", "a", "c"]);
        assert!(buckets.has("a") && !buckets.has("d"));
    }
}
