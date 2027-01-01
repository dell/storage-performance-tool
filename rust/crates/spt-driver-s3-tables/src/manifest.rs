//! What a snapshot names: a list of manifests, each of which has files.
use apache_avro::{
    Codec, Reader, Schema, Writer,
    schema::RecordSchema,
    types::Value::{self, Array, Boolean, Bytes, Int, Long, Null, Record, Union},
};
use serde_json::json;
use std::{collections::HashMap, sync::Arc, sync::LazyLock};

/// A manifest as the list has it.
#[derive(Clone, Debug, PartialEq)]
pub struct Manifest {
    pub path: String,
    pub length: i64,
    pub spec: i32,
    /// 0 for data, and 1 for what is deleted from it.
    pub content: i32,
    pub sequence: i64,
    /// The lowest one of its files.
    pub oldest: i64,
    pub snapshot: i64,
    /// Added, existing and deleted ones.
    pub files: [i32; 3],
    pub rows: [i64; 3],
    /// For each field that its files are partitioned by. SPT makes none, but a
    /// table can have had some, and readers look for what belongs to them.
    /// None if the writer of the list did not say anything.
    pub partitions: Option<Vec<Partition>>,
    pub key: Option<Vec<u8>>,
}

/// What a field has in a manifest: the values of [PARTITION].
pub type Partition = [Value; 4];

/// A data file of a table.
#[derive(Clone, Debug, PartialEq)]
pub struct DataFile {
    pub path: String,
    pub rows: i64,
    pub size: i64,
}

/// The snapshot that has added a file, and its sequence number. A new file has
/// that of its manifest, which is not known yet.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub snapshot: i64,
    pub sequence: Option<i64>,
    pub file: Arc<DataFile>,
}

/// What a manifest says about its table.
#[derive(Debug, PartialEq)]
pub struct About {
    /// The JSON of the columns.
    pub schema: String,
    pub schema_id: i64,
    pub spec: i32,
}

const PARTITION: [(i64, &str); 4] = [
    (509, "contains_null"),
    (518, "contains_nan"),
    (510, "lower_bound"),
    (511, "upper_bound"),
];
const ADDED: i32 = 1;
const EXISTING: i32 = 0;

fn optional(kind: &str) -> serde_json::Value {
    json!(["null", kind])
}

fn schema(name: &str, fields: &[(i32, &str, serde_json::Value)]) -> serde_json::Value {
    let fields = fields.iter().map(|(id, name, kind)| {
        let mut field = json!({"name": name, "type": kind, "field-id": id});
        if kind.is_array() {
            field["default"] = serde_json::Value::Null;
        }
        field
    });
    json!({"type": "record", "name": name, "fields": fields.collect::<Vec<_>>()})
}

fn parsed(schema: serde_json::Value) -> Schema {
    Schema::parse(schema).expect("a schema of this module")
}

static LIST: LazyLock<Schema> = LazyLock::new(|| {
    let kinds = [
        json!("boolean"),
        optional("boolean"),
        optional("bytes"),
        optional("bytes"),
    ];
    let mut kinds = kinds.into_iter();
    let bound = PARTITION.map(|(id, name)| (id as i32, name, kinds.next().expect("one for each")));
    let bounds = json!({"type": "array", "items": schema("r508", &bound), "element-id": 508});
    parsed(schema(
        "manifest_file",
        &[
            (500, "manifest_path", json!("string")),
            (501, "manifest_length", json!("long")),
            (502, "partition_spec_id", json!("int")),
            (517, "content", json!("int")),
            (515, "sequence_number", json!("long")),
            (516, "min_sequence_number", json!("long")),
            (503, "added_snapshot_id", json!("long")),
            (504, "added_files_count", json!("int")),
            (505, "existing_files_count", json!("int")),
            (506, "deleted_files_count", json!("int")),
            (512, "added_rows_count", json!("long")),
            (513, "existing_rows_count", json!("long")),
            (514, "deleted_rows_count", json!("long")),
            (507, "partitions", json!(["null", bounds])),
            (519, "key_metadata", optional("bytes")),
        ],
    ))
});

static MANIFEST: LazyLock<Schema> = LazyLock::new(|| {
    let file = [
        (134, "content", json!("int")),
        (100, "file_path", json!("string")),
        (101, "file_format", json!("string")),
        (102, "partition", schema("r102", &[])),
        (103, "record_count", json!("long")),
        (104, "file_size_in_bytes", json!("long")),
    ];
    parsed(schema(
        "manifest_entry",
        &[
            (0, "status", json!("int")),
            (1, "snapshot_id", optional("long")),
            (3, "sequence_number", optional("long")),
            (4, "file_sequence_number", optional("long")),
            (2, "data_file", schema("r2", &file)),
        ],
    ))
});

fn some(value: Value) -> Value {
    Union(1, Box::new(value))
}

fn maybe(value: Option<Value>) -> Value {
    value.map_or_else(|| Union(0, Box::new(Null)), some)
}

/// A file with `records` and what its header says beside their schema.
fn file(
    schema: &Schema,
    header: &[(&str, String)],
    records: impl Iterator<Item = Value>,
) -> Result<Vec<u8>, String> {
    // As Iceberg itself does it. Not every reader knows a file that does not
    // name its compression, which is how this crate says that there is none.
    let codec = Codec::Deflate(Default::default());
    let write = || {
        let mut writer = Writer::with_codec(schema, Vec::new(), codec)?;
        for (name, value) in header {
            writer.add_user_metadata((*name).to_owned(), value)?;
        }
        for record in records {
            writer.append_value(record)?;
        }
        writer.into_inner()
    };
    write().map_err(|err: apache_avro::Error| format!("a manifest was not written: {err}"))
}

/// The values of a record of `schema`, in the order of its fields.
fn record(schema: &Schema, values: Vec<Value>) -> Value {
    let Schema::Record(record) = schema else {
        unreachable!("the schemas of this module are records");
    };
    let names = record.fields.iter().map(|field| field.name.clone());
    Record(names.zip(values).collect())
}

fn bounds(partition: &Partition) -> Value {
    let names = PARTITION.iter().map(|(_, name)| (*name).to_owned());
    let values = partition.iter().map(|value| match value {
        Null => maybe(None),
        Boolean(_) | Bytes(_) => some(value.clone()),
        _ => unreachable!("read_list lets nothing else pass"),
    });
    let mut all: Vec<_> = names.zip(values).collect();
    // Only this one always has a value.
    all[0].1 = partition[0].clone();
    Record(all)
}

/// The list of the manifests of a snapshot.
pub fn list<'a>(
    manifests: impl Iterator<Item = &'a Manifest>,
    (snapshot, parent, sequence): (i64, Option<i64>, i64),
) -> Result<Vec<u8>, String> {
    let header = [
        ("snapshot-id", snapshot.to_string()),
        (
            "parent-snapshot-id",
            parent.map_or_else(|| "null".into(), |id| id.to_string()),
        ),
        ("sequence-number", sequence.to_string()),
        ("format-version", "2".into()),
    ];
    let records = manifests.map(|manifest| {
        let [added, existing, deleted] = manifest.files;
        let rows = manifest.rows;
        let values = vec![
            Value::String(manifest.path.clone()),
            Long(manifest.length),
            Int(manifest.spec),
            Int(manifest.content),
            Long(manifest.sequence),
            Long(manifest.oldest),
            Long(manifest.snapshot),
            Int(added),
            Int(existing),
            Int(deleted),
            Long(rows[0]),
            Long(rows[1]),
            Long(rows[2]),
            maybe(
                (manifest.partitions.as_ref()).map(|all| Array(all.iter().map(bounds).collect())),
            ),
            maybe(manifest.key.clone().map(Bytes)),
        ];
        record(&LIST, values)
    });
    file(&LIST, &header, records)
}

/// A manifest with data files. Those with a sequence number were in the table
/// before.
pub fn manifest(about: &About, entries: &[Entry]) -> Result<Vec<u8>, String> {
    let header = [
        ("schema", about.schema.clone()),
        ("schema-id", about.schema_id.to_string()),
        ("partition-spec", "[]".into()),
        ("partition-spec-id", about.spec.to_string()),
        ("format-version", "2".into()),
        ("content", "data".into()),
    ];
    let names = [
        "content",
        "file_path",
        "file_format",
        "partition",
        "record_count",
        "file_size_in_bytes",
    ];
    let records = entries.iter().map(|entry| {
        let DataFile { path, rows, size } = &*entry.file;
        let data = [
            Int(0),
            Value::String(path.clone()),
            Value::String("PARQUET".into()),
            Record(Vec::new()),
            Long(*rows),
            Long(*size),
        ];
        let status = entry.sequence.map_or(ADDED, |_| EXISTING);
        let values = vec![
            Int(status),
            some(Long(entry.snapshot)),
            maybe(entry.sequence.map(Long)),
            maybe(entry.sequence.map(Long)),
            Record(names.iter().map(ToString::to_string).zip(data).collect()),
        ];
        record(&MANIFEST, values)
    });
    file(&MANIFEST, &header, records)
}

/// The places of fields by their numbers.
fn places(schema: &RecordSchema) -> HashMap<i64, usize> {
    let fields = schema.fields.iter().enumerate();
    fields
        .filter_map(|(place, field)| {
            Some((field.custom_attributes.get("field-id")?.as_i64()?, place))
        })
        .collect()
}

/// Likewise of those of the records in a list.
fn inner_places(schema: &Schema) -> Option<HashMap<i64, usize>> {
    match schema {
        Schema::Union(union) => union.variants().iter().find_map(inner_places),
        Schema::Array(array) => inner_places(&array.items),
        Schema::Record(record) => Some(places(record)),
        _ => None,
    }
}

/// The value with this number, whether it is optional or not.
fn take(values: &mut [(String, Value)], places: &HashMap<i64, usize>, id: i64) -> Option<Value> {
    let value = std::mem::replace(&mut values.get_mut(*places.get(&id)?)?.1, Null);
    match value {
        Union(_, inner) => Some(*inner),
        value => Some(value),
    }
}

fn partition(value: Value, places: &HashMap<i64, usize>) -> Option<Partition> {
    let Record(mut values) = value else {
        return None;
    };
    let [nulls, nans, lowest, highest] =
        PARTITION.map(|(id, _)| take(&mut values, places, id).unwrap_or(Null));
    let valid = matches!(nulls, Boolean(_))
        && matches!(nans, Boolean(_) | Null)
        && [&lowest, &highest]
            .iter()
            .all(|one| matches!(one, Bytes(_) | Null));
    valid.then_some([nulls, nans, lowest, highest])
}

/// Read a list, which any writer can have made. Its fields have the numbers
/// that Iceberg gives them, but not always these names.
pub fn read_list(data: &[u8]) -> Result<Vec<Manifest>, String> {
    let wrong = |what: &str| format!("the manifest list of the table {what}");
    let reader = Reader::new(data).map_err(|err| wrong(&format!("is not readable: {err}")))?;
    let Schema::Record(schema) = reader.writer_schema() else {
        return Err(wrong("has no records"));
    };
    let places = places(schema);
    let parts = places.get(&507).map(|place| &schema.fields[*place].schema);
    let parts = parts.and_then(inner_places).unwrap_or_default();
    let mut all = Vec::new();
    for value in reader {
        let value = value.map_err(|err| wrong(&format!("is not readable: {err}")))?;
        let Record(mut values) = value else {
            return Err(wrong("has no records"));
        };
        let mut take = |id: i64| take(&mut values, &places, id);
        let mut number = |id: i64| match take(id) {
            Some(Int(n)) => Ok(i64::from(n)),
            Some(Long(n)) => Ok(n),
            _ => Err(wrong(&format!("has no number in field {id}"))),
        };
        let small = |n: i64| i32::try_from(n).map_err(|_| wrong("has a number that is too large"));
        let manifest = Manifest {
            path: String::new(),
            length: number(501)?,
            spec: small(number(502)?)?,
            content: small(number(517)?)?,
            sequence: number(515)?,
            oldest: number(516)?,
            snapshot: number(503)?,
            files: [
                small(number(504)?)?,
                small(number(505)?)?,
                small(number(506)?)?,
            ],
            rows: [number(512)?, number(513)?, number(514)?],
            partitions: match take(507) {
                Some(Array(all)) => {
                    let all = all.into_iter().map(|one| partition(one, &parts));
                    let all: Option<_> = all.collect();
                    Some(all.ok_or_else(|| wrong("has unknown bounds of partitions"))?)
                }
                _ => None,
            },
            key: match take(519) {
                Some(Bytes(key)) => Some(key),
                _ => None,
            },
        };
        let Some(Value::String(path)) = take(500) else {
            return Err(wrong("has a manifest without a path"));
        };
        all.push(Manifest { path, ..manifest });
    }
    Ok(all)
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub fn example(n: i32) -> Manifest {
        Manifest {
            path: format!("s3://place/metadata/{n}.avro"),
            length: 7000 + i64::from(n),
            spec: 0,
            content: 0,
            sequence: 5,
            oldest: 3,
            snapshot: i64::MAX - 1,
            files: [n, 1, 2],
            rows: [10, 20, 30],
            partitions: match n {
                4 => Some(vec![
                    [Boolean(true), Null, Bytes(vec![1]), Bytes(vec![2])],
                    [Boolean(false), Boolean(true), Null, Null],
                ]),
                5 => None,
                _ => Some(Vec::new()),
            },
            key: (n > 1).then(|| vec![1, 2, 3]),
        }
    }

    #[test]
    fn a_list_is_read_as_it_was_written() {
        let all: Vec<_> = (0..300).map(example).collect();
        let data = list(all.iter(), (4, Some(3), 9)).unwrap();
        assert_eq!(read_list(&data).unwrap(), all);
        let reader = Reader::new(&*data).unwrap();
        assert_eq!(reader.user_metadata()["parent-snapshot-id"], b"3");
        assert!(read_list(&data[..data.len() - 1]).is_err());
        assert!(read_list(b"{}").is_err());
    }

    #[test]
    fn a_manifest_says_what_its_files_are() {
        let file = |rows| {
            Arc::new(DataFile {
                path: format!("s3://place/data/{rows}.parquet"),
                rows,
                size: 9,
            })
        };
        let about = About {
            schema: "{}".into(),
            schema_id: 3,
            spec: 4,
        };
        let entries = [
            Entry {
                snapshot: 1,
                sequence: Some(2),
                file: file(5),
            },
            Entry {
                snapshot: 8,
                sequence: None,
                file: file(6),
            },
        ];
        let data = manifest(&about, &entries).unwrap();
        let reader = Reader::new(&*data).unwrap();
        assert_eq!(reader.user_metadata()["partition-spec-id"], b"4");
        let schema = serde_json::to_value(reader.writer_schema()).unwrap();
        let text = schema.to_string();
        for id in [0, 1, 2, 3, 4, 100, 101, 102, 103, 104, 134] {
            assert!(text.contains(&format!("\"field-id\":{id}")), "{id}: {text}");
        }
        let found: Vec<_> = reader.map(Result::unwrap).collect();
        let Record(first) = &found[0] else { panic!() };
        assert_eq!((&first[0].1, &first[2].1), (&Int(0), &some(Long(2))));
        let Record(second) = &found[1] else { panic!() };
        assert_eq!((&second[0].1, &second[2].1), (&Int(1), &maybe(None)));
    }
}
