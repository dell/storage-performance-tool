//! Objects that a load finds in the storage before it starts, as its settings
//! name a place and no list of them.
use crate::items::{integer, setting};
use serde_json::Value;

/// Where they are, and what the name of one says about its data.
pub struct Search {
    path: String,
    prefix: String,
    radix: u32,
}

impl Search {
    /// Of the settings of `item`, which have this `item.input.path`.
    pub(crate) fn parse(item: &Value, path: &str) -> Result<Self, String> {
        let naming = &item["naming"];
        let radix = integer(&naming["radix"], 36)?;
        let radix = u32::try_from(radix).ok().filter(|n| (2..=36).contains(n));
        Ok(Self {
            path: path.strip_suffix('/').unwrap_or(path).to_owned(),
            prefix: setting(&naming["prefix"], "")?.to_owned(),
            radix: radix.ok_or("invalid item.naming.radix")?,
        })
    }

    /// As the settings have it, without one slash at its end.
    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Where the data of an object begins, if SPT has given it this `name`. As
    /// in v5, that is what comes after the last slash behind the `prefix`.
    pub fn offset(&self, name: &str, prefix: &str) -> Option<u64> {
        let rest = name.strip_prefix(prefix)?;
        let id = rest.rsplit_once('/').map_or(rest, |(_, id)| id);
        u64::try_from(i64::from_str_radix(id, self.radix).ok()?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn names_of_spt_say_where_their_data_begins() {
        let of = |radix| Search::parse(&json!({"naming": {"radix": radix}}), "/b/").unwrap();
        let search = of(json!(null));
        assert_eq!((search.path(), search.prefix()), ("/b", ""));
        for (name, prefix, offset) in [
            ("z", "", Some(35)),
            ("a/z", "", Some(35)),
            ("a/sx/Z", "a/", Some(35)),
            ("az", "a", Some(35)),
            ("a", "a", None),
            ("a/", "", None),
            ("b", "a", None),
            ("-1", "", None),
            ("a.b", "", None),
            ("1y2p0ij32e8e7", "", Some(i64::MAX as u64)),
            ("1y2p0ij32e8e8", "", None),
        ] {
            assert_eq!(search.offset(name, prefix), offset, "{name}");
        }
        assert_eq!(of(json!(2)).offset("12", ""), None);
        for radix in [json!(1), json!(37), json!("x")] {
            assert!(Search::parse(&json!({"naming": {"radix": radix}}), "").is_err());
        }
    }
}
