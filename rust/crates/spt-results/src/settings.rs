//! What a summary reads from the `config.yaml` of a step.
use serde::Deserialize;
use serde_yaml_ng::{Deserializer, Value};
use std::path::Path;

/// Zero or none is a limit that is off.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Settings {
    pub run: Option<i64>,
    /// Like the seed of a read, it writes no totals.
    pub quiet: bool,
    /// Parts of an object are read.
    pub ranged: bool,
    /// None if a step has several loads, as its first one does not speak for
    /// the others.
    pub limits: Option<Limits>,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Limits {
    /// In lower case.
    pub operation: String,
    pub count: u64,
    pub failures: u64,
    pub rate: bool,
    pub seconds: f64,
    pub sized: bool,
    /// Its lifecycle counts requests and not objects.
    pub multipart: bool,
}

/// Seconds, or a number with the unit of an engine.
fn seconds(value: &Value) -> Option<f64> {
    let Some(text) = value.as_str() else {
        return value.as_f64();
    };
    let text = text.trim();
    let (count, unit) = match text.find(|c: char| !c.is_ascii_digit()) {
        Some(at) => text.split_at(at),
        None => (text, ""),
    };
    let scale = match &*unit.to_ascii_lowercase() {
        "" | "s" | ".seconds" => 1,
        "m" | ".minutes" => 60,
        "h" | ".hours" => 3600,
        "d" | ".days" => 86400,
        _ => return None,
    };
    let count: u64 = if count.is_empty() {
        0
    } else {
        count.parse().ok()?
    };
    Some(count as f64 * f64::from(scale))
}

/// Any size but a zero, whatever its unit.
fn is_size(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Number(number) => number.as_f64() != Some(0.0),
        Value::String(text) => {
            let number = text
                .trim()
                .trim_end_matches(|c: char| c.is_ascii_alphabetic());
            !text.trim().is_empty() && number.trim_end().parse() != Ok(0.0)
        }
        _ => true,
    }
}

impl Settings {
    pub(crate) fn read(path: &Path) -> Self {
        let text = crate::read(path).ok();
        let text = text.and_then(|text| String::from_utf8(text).ok());
        text.map(|text| Self::parse(&text)).unwrap_or_default()
    }

    fn parse(text: &str) -> Self {
        let mut documents = Deserializer::from_str(text).map(Value::deserialize);
        let Some(Ok(all)) = documents.next() else {
            return Self::default();
        };
        let at = |path: &str| {
            let found = path.split('.').try_fold(&all, |value, key| value.get(key));
            found.unwrap_or(&Value::Null)
        };
        let count = |path| {
            at(path)
                .as_i64()
                .map_or(0, |n| u64::try_from(n).unwrap_or(0))
        };
        let limits = Limits {
            operation: at("load.op.type")
                .as_str()
                .unwrap_or_default()
                .trim()
                .to_lowercase(),
            count: count("load.op.limit.count"),
            failures: count("load.op.limit.fail.count"),
            rate: at("load.op.limit.fail.rate").as_bool() == Some(true),
            seconds: seconds(at("load.step.limit.time")).unwrap_or(0.0),
            sized: is_size(at("load.step.limit.size")),
            multipart: is_size(at("item.data.ranges.threshold")),
        };
        let reads = ["", "read"].contains(&&*limits.operation);
        Self {
            run: at("run.id").as_i64(),
            quiet: at("output.metrics.summary.persist").as_bool() == Some(false),
            ranged: reads && !at("load.op.read.range.size").is_null(),
            limits: documents.next().is_none().then_some(limits),
        }
    }
}

#[test]
fn limits_are_those_of_an_engine() {
    let text = "
run: {id: 7}
item: {data: {ranges: {threshold: 0B}}}
load:
  op: {type: CREATE, limit: {count: 20, fail: {count: 100000, rate: true}}}
  step: {limit: {time: 2m, size: 0}}
output: {metrics: {summary: {persist: false}}}
";
    let one = Settings::parse(text);
    let limits = Limits {
        operation: "create".into(),
        count: 20,
        failures: 100_000,
        rate: true,
        seconds: 120.0,
        ..Limits::default()
    };
    let expected = Settings {
        run: Some(7),
        quiet: true,
        ranged: false,
        limits: Some(limits),
    };
    assert_eq!(one, expected);
    let several = Settings::parse(&format!("{text}---\nload: {{}}\n"));
    assert_eq!(
        several,
        Settings {
            limits: None,
            ..expected
        }
    );
    assert_eq!(Settings::parse("a: ["), Settings::default());

    let times = ["5", "5s", "2H", "1.hours", "7.DAYS", "", "1.5s", "3w"];
    let times = times.map(|text| seconds(&text.into()));
    assert_eq!(
        times,
        [
            Some(5.0),
            Some(5.0),
            Some(7200.0),
            Some(3600.0),
            Some(604_800.0),
            Some(0.0),
            None,
            None
        ]
    );
    let sizes = ["", "0", "0 MB", "0.00GB", "1", "10KB", "odd"];
    assert_eq!(
        sizes.map(|text| is_size(&text.into())),
        [false, false, false, false, true, true, true]
    );
}
