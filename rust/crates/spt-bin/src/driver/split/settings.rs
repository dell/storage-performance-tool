//! Which objects a load stores or reads in parts.
use crate::driver::{cells, special};
use serde_json::Value;
use spt_core::{OpType, StepKind, range::Policy};
use spt_data::SizeBounds;

/// The setting for the size of a part. Larger objects have several.
const THRESHOLD: &str = "item.data.ranges.threshold";

/// The settings `item.data.ranges.threshold` and
/// `storage.driver.limit.multipart` of a load.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Settings {
    pub threshold: u64,
    /// How many objects can have started, and how many parts of each can be
    /// under way. 0 leaves it open.
    pub objects: usize,
    pub parts: usize,
    /// The other reads are whole.
    reads: bool,
    /// Reads have the content of their objects.
    content: bool,
}

/// That of the settings, where 0 is none.
fn threshold(v: &Value) -> Result<u64, String> {
    let size = &v["item"]["data"]["ranges"]["threshold"];
    let bytes = match size {
        Value::Null => Some(0),
        Value::String(text) => spt_core::size::parse_engine(text.trim()),
        size => size.as_u64(),
    };
    bytes.ok_or_else(|| format!("{THRESHOLD} requires a size"))
}

fn has_content(v: &Value) -> bool {
    !special::has_tags(v) && !spt_core::reads_metadata_only(v)
}

/// Why none of these operations has parts although the settings ask for them.
fn whole(v: &Value, op: OpType) -> Option<&'static str> {
    if !spt_core::uses_s3(v) {
        Some("no data goes anywhere")
    } else if op != OpType::Read {
        None
    } else if !has_content(v) {
        Some("these reads do not ask for the content of objects")
    } else if spt_core::in_metadata_mode(v) || cells::compares(v) {
        Some("each object is read whole to verify it")
    } else {
        None
    }
}

/// Whether the settings of this load ask for objects in parts.
pub(crate) fn are_asked(v: &Value, op: OpType) -> Result<bool, String> {
    Ok(threshold(v)? > 0 && matches!(op, OpType::Create | OpType::Read))
}

impl Settings {
    /// None for a load whose objects are never in parts.
    pub fn parse(v: &Value, op: OpType, kind: StepKind) -> Result<Option<Self>, String> {
        if !are_asked(v, op)? {
            return Ok(None);
        }
        let threshold = threshold(v)?;
        if Policy::from_config(v)?.is_some() {
            return Err("load.op.read.range conflicts with active item.data.ranges fixed, random or threshold settings".into());
        }
        if op == OpType::Read && cells::is_ranged(v)? {
            return Err(format!(
                "{THRESHOLD} cannot divide reads that have item.data.ranges.random or item.data.ranges.fixed"
            ));
        }
        // A mixed step stores and reads objects.
        let mixed = kind == StepKind::Mixed;
        if whole(v, if mixed { OpType::Create } else { op }).is_some() {
            return Ok(None);
        }
        let limit = |name: &str| {
            let limit = &v["storage"]["driver"]["limit"]["multipart"][name];
            let limit = match limit {
                Value::Null => Some(0),
                Value::String(text) => text.trim().parse().ok(),
                limit => limit.as_u64(),
            };
            let limit = limit.filter(|limit| *limit <= i32::MAX as u64);
            limit.map(|limit| limit as usize).ok_or_else(|| {
                format!("storage.driver.limit.multipart.{name} requires a non-negative integer")
            })
        };
        Ok(Some(Self {
            threshold,
            objects: limit("objects")?,
            parts: limit("parts")?,
            reads: whole(v, OpType::Read).is_none(),
            content: has_content(v),
        }))
    }

    /// What the log says of a load that does not do what these settings ask
    /// for.
    pub fn note(v: &Value, op: OpType, kind: StepKind) -> Option<String> {
        if !matches!(op, OpType::Create | OpType::Read) || threshold(v).unwrap_or_default() == 0 {
            return None;
        }
        let op = match kind {
            StepKind::Mixed => OpType::Read,
            _ => op,
        };
        whole(v, op).map(|why| format!("{THRESHOLD} has no effect here, {why}"))
    }

    /// Whether large objects of such an operation are in parts.
    pub fn splits(&self, op: OpType) -> bool {
        op == OpType::Create || (op == OpType::Read && self.reads)
    }

    /// Whether a good answer to such a request means that data has moved.
    pub fn moves(&self, op: OpType) -> bool {
        op == OpType::Create || (op == OpType::Read && self.content)
    }

    /// None if all objects of a load are too small.
    pub fn fit(self, payloads: &[(OpType, SizeBounds)]) -> Result<Option<Self>, String> {
        let payloads = payloads.iter().filter(|(op, _)| self.splits(*op));
        let sizes = payloads.flat_map(|(_, sizes)| &sizes.ranges);
        let largest = sizes.map(|range| range[1]).max().unwrap_or_default();
        if u32::try_from(largest.div_ceil(self.threshold)).is_err() {
            return Err(format!(
                "{THRESHOLD} is too small for an object of {largest} bytes, which would have more than {} parts",
                u32::MAX
            ));
        }
        Ok((largest > self.threshold).then_some(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn settings(threshold: Value) -> Value {
        json!({
            "item": {"data": {"ranges": {"threshold": threshold}}},
            "load": {"op": {"read": {"range": {"size": null}}}},
            "storage": {
                "driver": {"type": "s3", "limit": {"multipart": {"objects": 0, "parts": 0}}},
                "integrity": {"mode": "none"},
            }
        })
    }

    fn parse(v: &Value, op: OpType) -> Result<Option<Settings>, String> {
        Settings::parse(v, op, StepKind::Ordinary)
    }

    #[test]
    fn a_size_says_which_objects_have_parts() {
        for (size, expected) in [
            (json!(0), None),
            (json!("0"), None),
            (json!(7), Some(7)),
            (json!("5MB"), Some(5 << 20)),
            (json!("1.5KB"), Some(1536)),
        ] {
            let v = settings(size.clone());
            for op in [OpType::Create, OpType::Read] {
                let found = parse(&v, op).unwrap();
                assert_eq!(found.map(|found| found.threshold), expected, "{size}");
                assert!(found.is_none_or(|found| found.splits(op)));
            }
            for op in [OpType::Delete, OpType::Stat, OpType::Noop, OpType::List] {
                assert_eq!(parse(&v, op), Ok(None));
            }
            assert_eq!(Settings::note(&v, OpType::Read, StepKind::Ordinary), None);
        }
        for size in [
            json!("x"),
            json!(-1),
            json!("-1"),
            json!(1.5),
            json!(true),
            json!([1]),
        ] {
            assert!(parse(&settings(size), OpType::Create).is_err());
        }
    }

    #[test]
    fn limits_are_numbers() {
        let mut v = settings(json!(8));
        v["storage"]["driver"]["limit"]["multipart"] = json!({"objects": 3, "parts": "4"});
        let found = parse(&v, OpType::Create).unwrap().unwrap();
        assert_eq!((found.objects, found.parts), (3, 4));
        for limit in [json!(-1), json!("x"), json!(1.5), json!(1u64 << 31)] {
            v["storage"]["driver"]["limit"]["multipart"]["parts"] = limit;
            let error = parse(&v, OpType::Create).unwrap_err();
            assert!(error.contains("multipart.parts requires"), "{error}");
        }
    }

    #[test]
    fn some_objects_are_always_whole() {
        let base = settings(json!(8));
        let whole = |v: &Value, op, kind| {
            let found = Settings::parse(v, op, kind).unwrap();
            assert!(!found.is_some_and(|found| found.splits(op)));
            assert!(Settings::note(v, op, kind).is_some());
            found
        };
        let mut mock = base.clone();
        mock["storage"]["driver"]["type"] = json!("dummy-mock");
        assert_eq!(whole(&mock, OpType::Create, StepKind::Ordinary), None);
        let mut verified = base.clone();
        verified["storage"]["integrity"]["mode"] = json!("metadata");
        assert_eq!(whole(&verified, OpType::Read, StepKind::Ordinary), None);
        let created = parse(&verified, OpType::Create).unwrap();
        assert!(created.unwrap().splits(OpType::Create));
        let mut metadata = base.clone();
        metadata["storage"]["net"] = json!({"http": {"read": {"metadata": {"only": true}}}});
        assert_eq!(whole(&metadata, OpType::Read, StepKind::Ordinary), None);
        // Its seed has parts then, and its reads have none.
        let mixed = Settings::parse(&metadata, OpType::Create, StepKind::Mixed);
        let mixed = mixed.unwrap().unwrap();
        assert!(mixed.splits(OpType::Create) && !mixed.splits(OpType::Read));
        assert!(mixed.moves(OpType::Create) && !mixed.moves(OpType::Read));
        let mixed = Settings::parse(&verified, OpType::Create, StepKind::Mixed);
        let mixed = mixed.unwrap().unwrap();
        assert!(!mixed.splits(OpType::Read) && mixed.moves(OpType::Read));
        let mut tags = base.clone();
        tags["storage"]["object"] = json!({"tagging": {"enabled": true}});
        assert_eq!(whole(&tags, OpType::Read, StepKind::Ordinary), None);
        let mut ranges = base;
        ranges["load"]["op"]["read"]["range"]["size"] = json!("4KB");
        let error = parse(&ranges, OpType::Read).unwrap_err();
        assert!(error.contains("conflicts with"), "{error}");
    }

    #[test]
    fn only_large_objects_have_parts() {
        let settings = parse(&settings(json!(10)), OpType::Create);
        let settings = settings.unwrap().unwrap();
        let sizes = |op, sizes: &[u64]| {
            let mut bounds = SizeBounds::default();
            sizes.iter().for_each(|size| bounds.record(*size));
            settings.fit(&[(OpType::Stat, SizeBounds::default()), (op, bounds)])
        };
        assert_eq!(sizes(OpType::Create, &[]), Ok(None));
        assert_eq!(sizes(OpType::Create, &[1, 10]), Ok(None));
        assert_eq!(sizes(OpType::Read, &[1, 11]), Ok(Some(settings)));
        assert_eq!(sizes(OpType::Stat, &[1, 11]), Ok(None));
        let most = 10 * u64::from(u32::MAX);
        assert_eq!(sizes(OpType::Create, &[most]), Ok(Some(settings)));
        assert!(sizes(OpType::Create, &[most + 1]).is_err());
    }
}
