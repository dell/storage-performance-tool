//! The metadata of an Iceberg table, and what an append makes of it.
use crate::{
    manifest::{self, About, DataFile, Manifest},
    rows,
};
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use uuid::Uuid;

/// Who has made a snapshot.
const ENGINE: &str = "spt";
/// How many snapshots of its own a table keeps, and how many names of earlier
/// metadata. Otherwise each commit would be larger than the one before.
const KEPT: usize = 100;
/// What SPT 5 has made of a table is one of the reasons for this.
const FOREIGN: &str = "the metadata of the table is not valid for Iceberg, as in tables that SPT 5 has written, so it needs a new table";
/// The branch that a table is read from.
const MAIN: &str = "main";

/// A table as one of its metadata files describes it. Each commit makes
/// another one.
#[derive(Clone, Debug)]
pub struct Table {
    /// The URI of the metadata. Empty if the service has only made room for
    /// the table.
    pub location: String,
    /// The URI below which all files of the table are.
    warehouse: String,
    metadata: Map<String, Value>,
    /// Those of the current snapshot, once somebody has read its list.
    pub manifests: Vec<Arc<Manifest>>,
}

/// A file for a table.
pub struct Append {
    pub snapshot: i64,
    pub file: Arc<DataFile>,
    /// It names that file only. The commit decides about its sequence number.
    pub manifest: Manifest,
    /// Another manifest that takes the place of some others.
    pub merged: Option<Merged>,
    pub now: i64,
}

/// A manifest with all files of those with the paths `of`.
#[derive(Clone)]
pub struct Merged {
    pub manifest: Manifest,
    pub of: Arc<HashSet<String>>,
}

/// A table after an append, with the files that say so.
pub struct Next {
    pub table: Table,
    pub document: Vec<u8>,
    /// The URI of the list of manifests, and its content.
    pub list: (String, Vec<u8>),
}

fn number(object: &Map<String, Value>, name: &str) -> Result<i64, String> {
    let value = object.get(name).and_then(Value::as_i64);
    value.ok_or_else(|| format!("the metadata of the table has no valid {name}"))
}

fn array<'a>(object: &'a Map<String, Value>, name: &str) -> &'a [Value] {
    object
        .get(name)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn push(object: &mut Map<String, Value>, name: &str, value: Value) {
    match object.get_mut(name) {
        Some(Value::Array(all)) => all.push(value),
        _ => drop(object.insert(name.into(), json!([value]))),
    }
}

/// The one of `all` whose `name` is `id`.
fn with_id<'a>(all: &'a [Value], name: &str, id: i64) -> Option<&'a Value> {
    all.iter().find(|one| one[name] == id)
}

impl Table {
    /// One that has nothing yet.
    pub fn empty(warehouse: &str) -> Self {
        let metadata = json!({
            "format-version": 2,
            "table-uuid": Uuid::new_v4().to_string(),
            "location": warehouse,
            "last-sequence-number": 0,
            "last-updated-ms": 0,
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
        });
        let Value::Object(metadata) = metadata else {
            unreachable!("it is an object");
        };
        Self {
            location: String::new(),
            warehouse: warehouse.to_owned(),
            metadata,
            manifests: Vec::new(),
        }
    }

    /// With the metadata from a location.
    pub fn parse(location: &str, warehouse: &str, document: &[u8]) -> Result<Self, String> {
        let metadata = serde_json::from_slice(document)
            .map_err(|err| format!("the metadata of the table is not readable: {err}"))?;
        Ok(Self {
            location: location.to_owned(),
            warehouse: warehouse.to_owned(),
            metadata,
            manifests: Vec::new(),
        })
    }

    /// Which table it is, whatever its name is.
    pub fn uuid(&self) -> Result<&str, String> {
        let uuid = self.metadata.get("table-uuid").and_then(Value::as_str);
        let uuid = uuid.filter(|uuid| !uuid.is_empty());
        uuid.ok_or_else(|| "the metadata of the table has no valid table-uuid".into())
    }

    fn current(&self) -> Result<Option<&Value>, String> {
        // A table that only seems to be empty would lose its files.
        let valid = |id: &Value| {
            let id = id.as_i64();
            id.ok_or("the metadata of the table has no valid current-snapshot-id")
        };
        let given = |id: Option<&Value>| id.filter(|id| !id.is_null()).map(valid).transpose();
        let id = given(self.metadata.get("current-snapshot-id"))?.filter(|id| *id != -1);
        let main = self
            .metadata
            .get("refs")
            .map(|refs| &refs[MAIN]["snapshot-id"]);
        if given(main)?.is_some_and(|main| Some(main) != id) {
            return Err("the metadata of the table names two current snapshots".into());
        }
        let Some(id) = id else {
            return Ok(None);
        };
        let found = with_id(array(&self.metadata, "snapshots"), "snapshot-id", id);
        let missing = || "the metadata of the table has no current snapshot, but names one";
        found.map(Some).ok_or_else(|| missing().into())
    }

    /// The URI of the manifests of the current snapshot, if it has one.
    pub fn list(&self) -> Result<Option<&str>, String> {
        let list = self.current()?.map(|current| {
            let list = current["manifest-list"].as_str();
            list.ok_or("the current snapshot of the table has no list of manifests")
        });
        Ok(list.transpose()?)
    }

    /// How many data files the table has, and how large they are, as far as
    /// its current snapshot says so.
    pub fn totals(&self) -> Result<(Option<u64>, Option<u64>), String> {
        let Some(current) = self.current()? else {
            return Ok((Some(0), Some(0)));
        };
        let total = |name: &str| current["summary"][name].as_str()?.parse().ok();
        Ok((total("total-data-files"), total("total-files-size")))
    }

    /// Whether the current snapshot says that the table has any.
    pub fn claims_files(&self) -> Result<bool, String> {
        let current = self.current()?;
        let claims = |name: &str| {
            let total = current.and_then(|current| current["summary"][name].as_str());
            total.is_some_and(|total| total.parse() != Ok(0u64))
        };
        Ok(claims("total-data-files") || claims("total-delete-files") || claims("total-records"))
    }

    /// The same number from its manifests.
    pub fn listed(&self) -> u64 {
        self.sum(|manifest| i64::from(manifest.files[0]) + i64::from(manifest.files[1]))
    }

    fn sum(&self, of: impl Fn(&Manifest) -> i64) -> u64 {
        let data = self
            .manifests
            .iter()
            .filter(|manifest| manifest.content == 0);
        data.map(|manifest| of(manifest).max(0) as u64).sum()
    }

    pub fn sequence(&self) -> i64 {
        number(&self.metadata, "last-sequence-number").unwrap_or_default()
    }

    /// Whether the table has this snapshot.
    pub fn has(&self, snapshot: i64) -> bool {
        let snapshots = array(&self.metadata, "snapshots");
        // The table forgets its oldest snapshots, but not their files.
        with_id(snapshots, "snapshot-id", snapshot).is_some()
            || self.manifests.iter().any(|one| one.snapshot == snapshot)
    }

    /// Whether both are states of the same table.
    pub fn is_same(&self, other: &Self) -> bool {
        let ids = self.uuid().ok().zip(other.uuid().ok());
        ids.is_some_and(|(one, other)| one.eq_ignore_ascii_case(other))
    }

    /// Whether this table was the other one before, or still is, so far as it
    /// says so itself.
    pub fn follows(&self, other: &Self) -> bool {
        let mut log = array(&self.metadata, "metadata-log").iter();
        !other.location.is_empty()
            && (self.location == other.location
                || log.any(|one| one["metadata-file"] == other.location))
    }

    /// Check that files of SPT can belong to the table. One without any
    /// columns gets theirs.
    pub fn fit(&mut self) -> Result<(), String> {
        let metadata = &mut self.metadata;
        if number(metadata, "format-version")? != 2 {
            return Err("the table has another format than version 2 of Iceberg".into());
        }
        number(metadata, "last-sequence-number")?;
        number(metadata, "last-updated-ms")?;
        let spec = number(metadata, "default-spec-id")?;
        let specs = array(metadata, "partition-specs");
        let spec = with_id(specs, "spec-id", spec).ok_or(FOREIGN)?;
        if !spec["fields"].as_array().is_some_and(Vec::is_empty) {
            return Err("the table has partitions, and SPT writes only to one without".into());
        }
        let current = number(metadata, "current-schema-id")?;
        let columns = number(metadata, "last-column-id")?;
        let fields = rows::fields();
        let schema = with_id(array(metadata, "schemas"), "schema-id", current);
        if schema.is_some_and(|schema| same_columns(&schema["fields"], &fields)) {
            return Ok(());
        }
        if columns != 0 || self.current()?.is_some() {
            return Err("the table has other columns than the files of SPT".into());
        }
        let metadata = &mut self.metadata;
        let ids = array(metadata, "schemas").iter();
        let id = ids.filter_map(|schema| schema["schema-id"].as_i64()).max();
        let id = id.map_or(0, |id| id + 1);
        let schema = json!({"type": "struct", "schema-id": id, "fields": fields});
        push(metadata, "schemas", schema);
        metadata.insert("current-schema-id".into(), id.into());
        metadata.insert("last-column-id".into(), rows::LAST_COLUMN.into());
        Ok(())
    }

    /// What the manifests of new files say about the table.
    pub fn about(&self) -> Result<About, String> {
        let schema_id = number(&self.metadata, "current-schema-id")?;
        let schemas = array(&self.metadata, "schemas");
        let schema = with_id(schemas, "schema-id", schema_id).map(Value::to_string);
        let spec = i32::try_from(number(&self.metadata, "default-spec-id")?);
        Ok(About {
            schema: schema.ok_or("the metadata of the table has no schema")?,
            schema_id,
            spec: spec.map_err(|_| "the metadata of the table has no valid default-spec-id")?,
        })
    }

    /// The URI of a new file for the metadata.
    pub fn place(&self, name: &str) -> String {
        format!("{}/metadata/{name}", self.warehouse)
    }

    /// The table with another file. Nothing else of it changes, except that
    /// the oldest snapshots from SPT are forgotten.
    pub fn append(&self, append: &Append) -> Result<Next, String> {
        let Append { snapshot, file, .. } = append;
        let sequence = self.sequence() + 1;
        let now = append.now.max(number(&self.metadata, "last-updated-ms")?);
        let parent = self.current()?;
        let parent_id = parent.and_then(|parent| parent["snapshot-id"].as_i64());

        let mut next = self.clone();
        let merged = append.merged.as_ref();
        if let Some(merged) = merged {
            next.manifests.retain(|one| !merged.of.contains(&one.path));
        }
        let own = merged.map(|merged| &merged.manifest).into_iter();
        for manifest in own.chain([&append.manifest]) {
            let new = manifest.files[0] > 0;
            next.manifests.push(Arc::new(Manifest {
                sequence,
                oldest: if new { sequence } else { manifest.oldest },
                ..manifest.clone()
            }));
        }
        let ids = (*snapshot, parent_id, sequence);
        let list = manifest::list(next.manifests.iter().map(|one| &**one), ids)?;
        let list = (
            self.place(&format!("snap-{snapshot}-{}.avro", Uuid::new_v4())),
            list,
        );

        // Other totals, such as those of deleted rows, stay as they are.
        let mut summary = Map::new();
        if let Some(Value::Object(before)) = parent.map(|parent| &parent["summary"]) {
            let totals = before.iter().filter(|(name, _)| name.starts_with("total-"));
            summary.extend(totals.map(|(name, value)| (name.clone(), value.clone())));
        } else {
            for name in ["delete-files", "position-deletes", "equality-deletes"] {
                summary.insert(format!("total-{name}"), "0".into());
            }
        }
        let size = self.totals()?.1.map(|size| size + file.size.max(0) as u64);
        for (name, value) in [
            ("operation", "append".to_owned()),
            ("engine-name", ENGINE.to_owned()),
            ("added-data-files", "1".to_owned()),
            ("added-records", file.rows.to_string()),
            ("added-files-size", file.size.to_string()),
            ("changed-partition-count", "1".to_owned()),
            ("total-data-files", next.listed().to_string()),
            (
                "total-records",
                next.sum(|one| one.rows[0] + one.rows[1]).to_string(),
            ),
        ] {
            summary.insert(name.into(), value.into());
        }
        if let Some(size) = size {
            summary.insert("total-files-size".into(), size.to_string().into());
        }

        let metadata = &mut next.metadata;
        let mut entry = json!({
            "snapshot-id": snapshot,
            "sequence-number": sequence,
            "timestamp-ms": now,
            "manifest-list": list.0,
            "summary": summary,
            "schema-id": number(metadata, "current-schema-id")?,
        });
        if let Some(parent) = parent_id {
            entry["parent-snapshot-id"] = parent.into();
        }
        push(metadata, "snapshots", entry);
        let entry = json!({"snapshot-id": snapshot, "timestamp-ms": now});
        push(metadata, "snapshot-log", entry);
        if !self.location.is_empty() {
            let before = number(metadata, "last-updated-ms")?;
            let entry = json!({"metadata-file": self.location, "timestamp-ms": before});
            push(metadata, "metadata-log", entry);
        }
        metadata.insert("last-sequence-number".into(), sequence.into());
        metadata.insert("last-updated-ms".into(), now.into());
        metadata.insert("current-snapshot-id".into(), (*snapshot).into());
        let refs = metadata.entry("refs").or_insert_with(|| json!({}));
        if !refs.is_object() {
            return Err(FOREIGN.into());
        }
        if refs[MAIN].is_object() {
            refs[MAIN]["snapshot-id"] = (*snapshot).into();
        } else {
            refs[MAIN] = json!({"snapshot-id": snapshot, "type": "branch"});
        }
        forget(metadata);
        next.location = self.place(&format!("{sequence:05}-{}.metadata.json", Uuid::new_v4()));
        let document = serde_json::to_vec(&next.metadata);
        Ok(Next {
            document: document.map_err(|err| err.to_string())?,
            table: next,
            list,
        })
    }
}

/// Whether the columns of a table are those of the files, whatever else it
/// says about them.
fn same_columns(given: &Value, fields: &Value) -> bool {
    let (Some(given), Some(fields)) = (given.as_array(), fields.as_array()) else {
        return false;
    };
    let same = |(one, other): (&Value, &Value)| {
        let mut names = ["id", "name", "type", "required"].iter();
        names.all(|name| one[name] == other[name])
    };
    given.len() == fields.len() && given.iter().zip(fields).all(same)
}

/// The snapshots that a table needs besides those that lead to its current
/// one: what a tag names, and the whole history of each other branch.
fn needed(metadata: &Map<String, Value>) -> HashSet<i64> {
    let all = array(metadata, "snapshots").iter();
    let parents: HashMap<i64, Option<i64>> = all
        .filter_map(|one| {
            let parent = one["parent-snapshot-id"].as_i64();
            Some((one["snapshot-id"].as_i64()?, parent))
        })
        .collect();
    let (mut needed, mut followed) = (HashSet::new(), HashSet::new());
    for (name, of) in metadata["refs"].as_object().into_iter().flatten() {
        let mut next = of["snapshot-id"].as_i64();
        needed.extend(next);
        if name == MAIN || of["type"] == "tag" {
            continue;
        }
        while let Some(id) = next.filter(|id| followed.insert(*id)) {
            needed.insert(id);
            next = parents.get(&id).copied().flatten();
        }
    }
    needed
}

/// Whether somebody has said how long the table keeps its history.
fn has_rules(metadata: &Map<String, Value>) -> bool {
    const RULES: [&str; 2] = ["min-snapshots-to-keep", "max-snapshot-age-ms"];
    let main = &metadata["refs"][MAIN];
    let properties = metadata.get("properties").and_then(Value::as_object);
    RULES.iter().any(|rule| !main[*rule].is_null())
        || (properties.into_iter().flatten()).any(|(name, _)| name.starts_with("history.expire."))
}

/// Drop what a commit would carry along forever: the oldest snapshots that SPT
/// has made, unless the table needs them, and old entries of the logs.
fn forget(metadata: &mut Map<String, Value>) {
    let needed = needed(metadata);
    let own = |one: &Value| {
        let id = one["snapshot-id"].as_i64();
        let number = one["sequence-number"].as_i64();
        let own = one["summary"]["engine-name"] == ENGINE;
        number.filter(|_| own && id.is_none_or(|id| !needed.contains(&id)))
    };
    let keeps_all = has_rules(metadata);
    if let Some(Value::Array(all)) = metadata.get_mut("snapshots") {
        // Their order in the metadata says nothing.
        let mut numbers: Vec<_> = all.iter().filter_map(own).collect();
        numbers.sort_unstable_by(|one, other| other.cmp(one));
        // The current one is one of those that the table needs.
        let least = numbers.get(KEPT - 2).filter(|_| !keeps_all).copied();
        all.retain(|one| own(one).is_none_or(|number| least.is_none_or(|least| number >= least)));
        let left = all.iter().filter_map(|one| one["snapshot-id"].as_i64());
        let left: HashSet<i64> = left.collect();
        if let Some(Value::Array(log)) = metadata.get_mut("snapshot-log") {
            // As for other writers, the log begins after the last gap.
            let gone = |one: &Value| {
                one["snapshot-id"]
                    .as_i64()
                    .is_none_or(|id| !left.contains(&id))
            };
            let gap = log.iter().rposition(gone).map_or(0, |last| last + 1);
            log.drain(..gap);
        }
    }
    if let Some(Value::Array(log)) = metadata.get_mut("metadata-log") {
        log.drain(..log.len().saturating_sub(KEPT));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn append(n: i64, merged: Option<Merged>) -> Append {
        let file = Arc::new(DataFile {
            path: format!("s3://place/data/{n}.parquet"),
            rows: 10,
            size: 1000,
        });
        let manifest = Manifest {
            path: format!("s3://place/metadata/{n}.avro"),
            length: 7,
            spec: 0,
            content: 0,
            sequence: 0,
            oldest: 0,
            snapshot: n,
            files: [1, 0, 0],
            rows: [10, 0, 0],
            partitions: Some(Vec::new()),
            key: None,
        };
        Append {
            snapshot: n,
            file,
            manifest,
            merged,
            now: 1000 - n,
        }
    }

    /// What a reader sees of the table after `next`.
    fn read(next: &Next) -> (Value, Vec<Manifest>) {
        let document: Value = serde_json::from_slice(&next.document).unwrap();
        let list = manifest::read_list(&next.list.1).unwrap();
        let table = Table::parse(&next.table.location, "s3://place", &next.document).unwrap();
        assert_eq!(table.list().unwrap(), Some(&*next.list.0));
        let all: Vec<_> = next
            .table
            .manifests
            .iter()
            .map(|one| (**one).clone())
            .collect();
        assert_eq!(list, all);
        (document, list)
    }

    #[test]
    fn an_append_keeps_what_was_there() {
        let mut table = Table::empty("s3://place");
        assert_eq!(table.totals().unwrap(), (Some(0), Some(0)));
        table.fit().unwrap();
        let first = table.append(&append(1, None)).unwrap();
        let (document, list) = read(&first);
        assert_eq!(
            (list.len(), &list[0].path[..]),
            (1, "s3://place/metadata/1.avro")
        );
        assert_eq!((list[0].sequence, list[0].oldest), (1, 1));
        assert!(document.get("metadata-log").is_none());
        assert_eq!(document["current-schema-id"], 1);
        assert_eq!(document["last-column-id"], 4);
        assert_eq!(document["last-updated-ms"], 999);
        assert!(document["snapshots"][0].get("parent-snapshot-id").is_none());

        let second = first.table.append(&append(2, None)).unwrap();
        let (document, list) = read(&second);
        assert_eq!((list.len(), list[0].sequence, list[1].sequence), (2, 1, 2));
        assert_eq!(document["last-updated-ms"], 999, "time does not go back");
        assert_eq!(
            document["metadata-log"][0]["metadata-file"],
            first.table.location.as_str()
        );
        let snapshot = &document["snapshots"][1];
        assert_eq!(snapshot["parent-snapshot-id"], 1);
        let summary = &snapshot["summary"];
        assert_eq!(summary["total-data-files"], "2");
        assert_eq!(summary["total-records"], "20");
        assert_eq!(summary["total-files-size"], "2000");
        assert_eq!(summary["total-delete-files"], "0");
        assert_eq!(
            document["refs"],
            json!({"main": {"snapshot-id": 2, "type": "branch"}})
        );
        assert!(second.table.has(1) && second.table.has(2) && !second.table.has(3));

        let merged = Merged {
            manifest: Manifest {
                path: "s3://place/metadata/m.avro".into(),
                files: [0, 2, 0],
                rows: [0, 20, 0],
                oldest: 1,
                ..append(3, None).manifest
            },
            of: Arc::new(list.iter().map(|one| one.path.clone()).collect()),
        };
        let third = second.table.append(&append(3, Some(merged))).unwrap();
        let (document, list) = read(&third);
        let sequences: Vec<_> = list.iter().map(|one| (one.sequence, one.oldest)).collect();
        assert_eq!(sequences, [(3, 1), (3, 3)]);
        let summary = &document["snapshots"][2]["summary"];
        assert_eq!(
            (&summary["total-data-files"], &summary["total-records"]),
            (&json!("3"), &json!("30"))
        );
    }

    #[test]
    fn only_old_snapshots_of_spt_are_forgotten() {
        let mut table = Table::empty("s3://place");
        table.fit().unwrap();
        let other = json!({"snapshot-id": 7000, "manifest-list": "s3://x/y", "summary": {}});
        push(&mut table.metadata, "snapshots", other);
        for n in 1..=250 {
            table = table.append(&append(n, None)).unwrap().table;
            if n == 3 {
                table.metadata["refs"]["tag"] = json!({"snapshot-id": 2, "type": "tag"});
            }
        }
        let snapshots = array(&table.metadata, "snapshots").iter();
        let snapshots: Vec<_> = snapshots
            .map(|one| one["snapshot-id"].as_i64().unwrap())
            .collect();
        let expected: Vec<_> = [7000, 2].into_iter().chain(151..=250).collect();
        assert_eq!(snapshots, expected);
        let log = array(&table.metadata, "snapshot-log");
        assert_eq!((log.len(), &log[0]["snapshot-id"]), (100, &json!(151)));
        assert_eq!(array(&table.metadata, "metadata-log").len(), 100);
        assert_eq!(table.manifests.len(), 250);
    }

    fn snapshots(table: &Table) -> Vec<i64> {
        let all = array(&table.metadata, "snapshots").iter();
        all.map(|one| one["snapshot-id"].as_i64().unwrap())
            .collect()
    }

    #[test]
    fn a_table_keeps_the_history_that_it_needs() {
        let mut table = Table::empty("s3://place");
        table.fit().unwrap();
        for n in 1..=100 {
            table = table.append(&append(n, None)).unwrap().table;
        }
        let next = |change: &dyn Fn(&mut Map<String, Value>)| {
            let mut table = table.clone();
            change(&mut table.metadata);
            let table = table.append(&append(101, None)).unwrap().table;
            snapshots(&table.append(&append(102, None)).unwrap().table)
        };
        assert_eq!(next(&|_| ()), (3..=102).collect::<Vec<_>>());
        let all: Vec<_> = (1..=102).collect();
        let branch = json!({"snapshot-id": 2, "type": "branch"});
        assert_eq!(next(&|of| of["refs"]["other"] = branch.clone()), all);
        // A tag needs no history, but hides none from a branch.
        let refs = |of: &mut Map<String, Value>| {
            of["refs"]["a"] = json!({"snapshot-id": 2, "type": "tag"});
            of["refs"]["z"] = json!({"snapshot-id": 3, "type": "branch"});
        };
        assert_eq!(next(&refs), all);
        let rule = json!(86_400_000);
        assert_eq!(
            next(&|of| of["refs"][MAIN]["max-snapshot-age-ms"] = rule.clone()),
            all
        );
        let rule = json!({"history.expire.min-snapshots-to-keep": "200"});
        assert_eq!(next(&|of| of["properties"] = rule.clone()), all);
        // Another writer can have another order.
        let mut reversed = next(&|of| of["snapshots"].as_array_mut().unwrap().reverse());
        reversed.sort_unstable();
        assert_eq!(reversed, (3..=102).collect::<Vec<_>>());
    }

    #[test]
    fn a_table_with_files_never_seems_empty() {
        let mut table = Table::empty("s3://place");
        table.fit().unwrap();
        let full = table.append(&append(1, None)).unwrap().table;
        assert!(full.list().unwrap().is_some());
        for (id, text) in [
            (json!("1"), "no valid"),
            (json!(-1), "two"),
            (Value::Null, "two"),
        ] {
            let mut table = full.clone();
            table.metadata.insert("current-snapshot-id".into(), id);
            assert!(table.list().unwrap_err().contains(text));
            assert!(table.append(&append(2, None)).is_err());
        }
        let mut table = full.clone();
        table.metadata.remove("refs");
        assert!(table.list().unwrap().is_some());
        table
            .metadata
            .insert("current-snapshot-id".into(), json!(-1));
        assert!(table.list().unwrap().is_none());
    }

    #[test]
    fn a_commit_outlives_its_snapshot() {
        let mut table = Table::empty("s3://place");
        table.fit().unwrap();
        for number in 1..=150 {
            assert!(!table.has(number));
            table = table.append(&append(number, None)).unwrap().table;
            assert!(table.has(1) && table.has(number));
        }
        table.manifests.remove(0);
        assert!(!table.has(1) && table.has(2));
    }

    #[test]
    fn other_tables_are_refused() {
        let table = Table::empty("s3://place");
        let refused = |change: &dyn Fn(&mut Map<String, Value>)| {
            let mut table = table.clone();
            change(&mut table.metadata);
            table.fit().unwrap_err()
        };
        let set = |name: &'static str, value: Value| {
            move |metadata: &mut Map<String, Value>| {
                drop(metadata.insert(name.into(), value.clone()))
            }
        };
        assert!(refused(&set("format-version", json!(3))).contains("format"));
        let spec = json!([{"spec-id": 0, "fields": [{"name": "x"}]}]);
        assert!(refused(&set("partition-specs", spec)).contains("partitions"));
        assert!(refused(&set("last-column-id", json!(2))).contains("columns"));
        assert!(refused(&set("last-updated-ms", json!("x"))).contains("last-updated-ms"));
        assert!(refused(&set("current-snapshot-id", json!(5))).contains("snapshot"));
        let fields = Value::Array(rows::fields().as_array().unwrap()[1..].to_vec());
        let schema = json!([{"schema-id": 0, "fields": fields}]);
        let other = |metadata: &mut Map<String, Value>| {
            metadata.insert("schemas".into(), schema.clone());
            metadata.insert("last-column-id".into(), 4.into());
        };
        assert!(refused(&other).contains("columns"));

        let mut own = table.clone();
        let mut fields = rows::fields();
        fields[0]["doc"] = "a number".into();
        let schema = json!([{"schema-id": 0, "fields": fields}]);
        own.metadata.insert("schemas".into(), schema);
        own.metadata.insert("last-column-id".into(), 4.into());
        own.fit().unwrap();
        assert_eq!(array(&own.metadata, "schemas").len(), 1);

        assert!(own.uuid().is_ok());
        for wrong in [Value::Null, json!(7), json!("")] {
            own.metadata.insert("table-uuid".into(), wrong);
            assert!(own.uuid().is_err());
        }
        own.metadata.remove("table-uuid");
        assert!(own.uuid().is_err());
    }
}
