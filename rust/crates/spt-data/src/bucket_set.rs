//! The buckets that a step spreads its new objects over.
use crate::items::{integer, setting};
use crate::manifest::first_segment;
use serde_json::Value;
use spt_core::buckets;
use std::collections::HashSet;

/// As `storage.targetBucket` sets it.
pub struct BucketSet {
    count: usize,
    /// Empty unless the settings list them.
    names: Vec<String>,
    /// The storage has buckets.
    real: bool,
}

fn listed(target: &Value) -> Result<Vec<String>, String> {
    let names = match &target["names"] {
        Value::Null => return Ok(Vec::new()),
        Value::Array(names) => names,
        _ => return Err("storage.targetBucket.names must be a list".into()),
    };
    let text = |name: &Value| match name {
        Value::Null => String::new(),
        Value::String(name) => name.clone(),
        other => other.to_string(),
    };
    let names: Vec<_> = names.iter().map(text).collect();
    // An empty list in a script or on the command line arrives like this.
    if names.iter().eq([""]) {
        return Ok(Vec::new());
    }
    if names.len() > buckets::MOST {
        return Err(format!(
            "storage.targetBucket.names lists {} buckets, at most {}",
            names.len(),
            buckets::MOST
        ));
    }
    let mut seen = HashSet::new();
    for (i, name) in names.iter().enumerate() {
        let problem = buckets::listed_problem(name)
            .or_else(|| (!seen.insert(name)).then(|| "repeats an earlier name".into()));
        if let Some(problem) = problem {
            return Err(format!(
                "storage.targetBucket.names[{i}] \"{name}\" {problem}"
            ));
        }
    }
    Ok(names)
}

impl BucketSet {
    pub fn parse(config: &Value) -> Result<Self, String> {
        let target = &config["storage"]["targetBucket"];
        let count = integer(&target["count"], 1)?;
        let most = buckets::MOST;
        let count = usize::try_from(count)
            .ok()
            .filter(|count| (1..=most).contains(count))
            .ok_or_else(|| {
                format!("storage.targetBucket.count must be between 1 and {most}, not {count}")
            })?;
        let names = listed(target)?;
        let real = spt_core::uses_s3(config);
        if names.is_empty() {
            return Ok(Self { count, names, real });
        }
        if count > 1 {
            return Err(format!(
                "storage.targetBucket.names lists {} buckets and cannot be combined with storage.targetBucket.count {count}: the list is the whole set, so set only one of them",
                names.len()
            ));
        }
        Ok(Self {
            count: names.len(),
            names,
            real,
        })
    }

    pub fn has_several(&self) -> bool {
        self.count > 1
    }

    pub fn is_listed(&self) -> bool {
        !self.names.is_empty()
    }

    /// The setting that makes the set as large as it is.
    pub fn setting(&self) -> String {
        if self.is_listed() {
            format!("storage.targetBucket.names ({} names)", self.count)
        } else {
            format!("storage.targetBucket.count {}", self.count)
        }
    }

    /// The path `base` in every bucket of the set. The ID of a new object
    /// chooses one of them.
    pub(crate) fn paths(&self, base: &str) -> Result<Vec<String>, String> {
        let trimmed = base.trim_matches('/');
        let (bucket, rest) = buckets::divide(trimmed);
        if self.real && !self.is_listed() && buckets::unnamed_text(bucket).is_some() {
            return Err("the initialization expression in the bucket segment of item.output.path must yield one bucket name".into());
        }
        if self.has_several() {
            let names = self.names(bucket)?;
            let paths = names.iter().map(|name| format!("/{name}{rest}"));
            return Ok(paths.collect());
        }
        // As in v5, nothing else changes in the path of a single bucket.
        let Some(name) = self.names.first() else {
            return Ok(vec![buckets::given(base).into_owned()]);
        };
        let root = match base.as_bytes().first() {
            None | Some(b'/') => "/",
            Some(_) => "",
        };
        let rest = buckets::given(buckets::divide(base).1);
        Ok(vec![format!("{root}{name}{rest}")])
    }

    fn names(&self, base: &str) -> Result<Vec<String>, String> {
        if self.is_listed() {
            return Ok(self.names.clone());
        }
        let count = self.count;
        if base.is_empty() {
            return Err(format!(
                "storage.targetBucket.count {count} requires item.output.path to name a base bucket"
            ));
        }
        buckets::generated(base, count)
            .map_err(|e| format!("storage.targetBucket.count {count}: {e}"))
    }

    /// The buckets in order, if there are several. None of them is known for
    /// a step that names no path to derive them from.
    pub fn members(&self, config: &Value) -> Result<Vec<String>, String> {
        if !self.has_several() {
            return Ok(Vec::new());
        }
        let item = &config["item"];
        let output = setting(&item["output"]["path"], "")?;
        let mut base = buckets::divide(output.trim_start_matches('/')).0;
        if base.is_empty() || buckets::unnamed_text(base).is_some() {
            base = first_segment(setting(&item["input"]["path"], "")?.trim_start_matches('/'));
        }
        if base.is_empty() && !self.is_listed() {
            return Ok(Vec::new());
        }
        self.names(base)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(target: Value) -> Result<BucketSet, String> {
        let driver = json!({"type": "s3"});
        BucketSet::parse(&json!({"storage":{"targetBucket":target, "driver":driver}}))
    }

    #[test]
    fn a_set_is_either_counted_or_listed() {
        for (target, several, listed) in [
            (json!({}), false, false),
            (json!({"count":1,"names":[]}), false, false),
            (json!({"count":1,"names":[""]}), false, false),
            (json!({"count":1,"names":["one"]}), false, true),
            (json!({"count":1000}), true, false),
            (json!({"count":1,"names":["a",7]}), true, true),
        ] {
            let set = parse(target.clone()).unwrap();
            assert_eq!(
                (set.has_several(), set.is_listed()),
                (several, listed),
                "{target}"
            );
        }
        let many: Vec<_> = (0..1001).map(|i| i.to_string()).collect();
        for (target, message) in [
            (
                json!({"count":0}),
                "count must be between 1 and 1000, not 0",
            ),
            (json!({"count":1001}), "between 1 and 1000, not 1001"),
            (json!({"names":many}), "lists 1001 buckets, at most 1000"),
            (
                json!({"count":2,"names":["a","b"]}),
                "lists 2 buckets and cannot be combined with storage.targetBucket.count 2",
            ),
            (
                json!({"names":["a","b","a"]}),
                "names[2] \"a\" repeats an earlier name",
            ),
            (json!({"names":["a",""]}), "names[1] \"\" must not be empty"),
        ] {
            let error = parse(target).err().unwrap();
            assert!(error.contains(message), "{error}");
        }
    }

    #[test]
    fn every_bucket_gets_the_rest_of_the_path() {
        let counted = parse(json!({"count":2})).unwrap();
        for base in ["/bench/a/b", "bench/a/b/", "//bench/a/b"] {
            let paths = counted.paths(base).unwrap();
            assert_eq!(paths, ["/bench-0/a/b", "/bench-1/a/b"], "{base}");
        }
        assert!(counted.paths("/").unwrap_err().contains("a base bucket"));
        let error = counted.paths("/Bench").unwrap_err();
        assert!(error.contains("count 2: the generated bucket name \"Bench-0\""));
        let listed = parse(json!({"names":["X","y"]})).unwrap();
        assert_eq!(listed.paths("/b/a/").unwrap(), ["/X/a", "/y/a"]);
        assert_eq!(listed.paths("").unwrap(), ["/X", "/y"]);
        // A single name only takes the place of the bucket.
        let one = parse(json!({"names":["X"]})).unwrap();
        for (base, path) in [
            ("/b/a/", "/X/a/"),
            ("b", "X"),
            ("", "/X"),
            ("/b", "/X"),
            ("//b/a", "/X/b/a"),
            ("//%{b/c}/a", "/X/b/c/a"),
        ] {
            assert_eq!(one.paths(base).unwrap(), [path], "{base}");
        }
        // Only a list does not need the bucket that an expression did not give.
        let single = parse(json!({})).unwrap();
        for base in ["/%{}/archive", "/%{x/y}/archive", "/%{}", "///%{}/a"] {
            for set in [&counted, &single] {
                assert!(set.paths(base).unwrap_err().contains("one bucket name"));
            }
            let rest = base.split_once('}').unwrap().1;
            let expected = [format!("/X{rest}"), format!("/y{rest}")];
            assert_eq!(listed.paths(base).unwrap(), expected);
        }
        // Without buckets, it is only a text.
        let other = BucketSet::parse(&json!({})).unwrap();
        assert_eq!(other.paths("/%{x/y}/archive").unwrap(), ["/x/y/archive"]);
    }

    #[test]
    fn members_are_known_without_new_objects() {
        let members = |item: Value, target: Value| {
            let config = json!({"item":item, "storage":{"targetBucket":target}});
            BucketSet::parse(&config).unwrap().members(&config)
        };
        let two = json!({"count":2});
        let output = json!({"output":{"path":"/b/x"}, "input":{"path":"/c"}});
        assert_eq!(members(output, two.clone()).unwrap(), ["b-0", "b-1"]);
        let input = json!({"input":{"path":"/c"}});
        assert_eq!(members(input.clone(), two.clone()).unwrap(), ["c-0", "c-1"]);
        assert!(members(input, json!({"count":1})).unwrap().is_empty());
        assert!(members(json!({}), two).unwrap().is_empty());
        let listed = json!({"names":["a","b"]});
        assert_eq!(members(json!({}), listed).unwrap(), ["a", "b"]);
        // They are those that have the new objects.
        let output = json!({"output":{"path":"//b/x"}});
        assert_eq!(members(output, json!({"count":2})).unwrap(), ["b-0", "b-1"]);
        let input = json!({"input":{"path":"//c/x"}});
        assert_eq!(members(input, json!({"count":2})).unwrap(), ["c-0", "c-1"]);
    }
}
