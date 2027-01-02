//! The result files that say what became of each request and each object.
use super::{
    Settings,
    batches::Batches,
    budget::Tally,
    files::{self, Digest, Output, Sorted},
    journal::{self, End, Entry},
    presence::{Fate, Marks, Phase, Presence},
};
use aws_lc_rs::digest::{Context, SHA256};
use serde::{Serialize, Serializer, ser::SerializeMap};
use spt_core::{OpType, StepKind, Stop};
use spt_data::Items;
use spt_integrity::{Completion, HEADER, Record, publish, write_record};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Seek, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};

/// The list of the objects, which the step keeps.
pub(crate) const SELECTION: &str = "verify-input.csv";
const TOTALS: &str = "delete.metrics.total";
const REQUESTS: &str = "delete.requests";
const OBJECTS: &str = "delete.objects";
const VERIFICATION: &str = "delete.verification";
/// What a later step can still have to delete.
const RESIDUAL: &str = "items";
const COMPLETE: &str = "delete.complete.json";

/// Whether only a step that deletes writes a file with this name, in lower case.
pub(crate) fn is_result(name: &str) -> bool {
    let tables = [TOTALS, REQUESTS, OBJECTS, VERIFICATION];
    tables.iter().any(|table| is_table(name, table))
}

/// Whether a step that deletes has a list or a record with this name, in lower
/// case, which other steps can also write.
pub(crate) fn is_list(name: &str) -> bool {
    let record = Completion::path(Path::new(SELECTION));
    [SELECTION, COMPLETE].contains(&name) || record.as_os_str() == name || is_table(name, RESIDUAL)
}

/// Whether the directory is that of a step that deletes, as its settings say.
/// Other steps can have several documents of those, and it has one.
pub(crate) fn is_in(dir: &Path) -> bool {
    // Somebody can have a pipe with this name, which has no end.
    let settings = publish::open(&dir.join("config.yaml")).and_then(io::read_to_string);
    let settings = serde_yaml_ng::from_str::<serde_json::Value>(&settings.unwrap_or_default());
    settings.is_ok_and(|v| {
        // A pipeline can have the setting for its loads, and they can change it.
        let op = crate::settings::operation(&v, StepKind::Ordinary);
        op == Ok(OpType::Delete) && super::are_asked(&v)
    })
}

/// Whether this is `table` of the step or of one of its engines.
fn is_table(name: &str, table: &str) -> bool {
    let rest = name.strip_prefix(table);
    let rest = rest.and_then(|rest| rest.strip_suffix(".csv"));
    rest.is_some_and(|rest| rest.is_empty() || rest.starts_with(".node-"))
}

const TOTALS_HEADER: &str = "schema_version,request_unit,object_unit,batch_unit,mode,configured_batch_size,selection_order,requests_attempted,requests_full_success,requests_partial,requests_failed,requests_unresolved,objects_selected,objects_attempted,objects_accepted,objects_failed,objects_unattempted,objects_unresolved,batch_actual_requests,batch_actual_objects,batch_full_count,batch_partial_count,terminal_reconciled\n";
const REQUESTS_HEADER: &str = "schema_version,request_id,batch_id,target_count,outcome,node,start_us,duration_us,latency_us\n";
const OBJECTS_HEADER: &str = "schema_version,request_id,target_id,target_index,bucket,key,size,version_id,outcome,error_classification,error\n";
const VERIFICATION_HEADER: &str = "schema_version,target_id,target_index,bucket,key,size,version_id,operational_outcome,pre_enabled,pre_presence,post_enabled,post_presence,correctness_failure,inconclusive,residual\n";

/// Note the fate of every object in `marks`. The sum has to be what the lanes
/// counted.
pub(crate) fn settle(
    journal: &File,
    batches: &Batches,
    size: u64,
    marks: &Marks,
) -> Result<Tally, String> {
    let mut tally = Tally::default();
    each(journal, batches, |entry, rows, _| {
        tally.count(&entry.end, rows.end - rows.start, size);
        for (row, (fate, ..)) in rows.zip(fates(&entry.end)) {
            if !marks.settle(row, fate) {
                return Err("a delete journal has a request twice".into());
            }
        }
        Ok(())
    })?;
    Ok(tally)
}

/// What became of each object of a request, in order, with the kind of its
/// error and the error.
fn fates<'a>(end: &'a End<'_>) -> impl Iterator<Item = (Fate, &'static str, &'a str)> {
    let mut refused = match end {
        End::Answered(refused) => &refused[..],
        _ => &[],
    }
    .iter()
    .peekable();
    (0..).map(move |place| match end {
        End::Answered(_) => match refused.next_if(|(other, _)| *other == place) {
            Some((_, reason)) => (Fate::Failed, "operational", &**reason),
            None => (Fate::Accepted, "none", ""),
        },
        End::Failed(reason) => (Fate::Failed, "operational", &**reason),
        End::Broken(reason) => (Fate::Failed, "protocol", &**reason),
        End::Unresolved => (Fate::Unresolved, "none", ""),
    })
}

fn each(
    mut journal: &File,
    batches: &Batches,
    visit: impl FnMut(Entry<'static>, Range<u64>, usize) -> Result<(), String>,
) -> Result<(), String> {
    journal
        .rewind()
        .map_err(|_| "cannot read a delete journal")?;
    journal::read(journal, batches, visit)
}

/// What one engine did with its objects.
pub(crate) struct Part<'a> {
    /// The name of the engine in the files.
    pub node: &'a str,
    /// None if there was no object for it.
    pub items: Option<&'a Items>,
    /// What each of its requests had.
    pub batches: &'a Batches,
    pub marks: &'a Marks,
    /// None if it never began.
    pub journal: Option<&'a File>,
    pub tally: Tally,
    /// Why it sent no more requests, if it sent any.
    pub stop: Option<Stop>,
    /// From its first request until the end of the last one.
    pub worked: Option<Duration>,
    /// It has looked for all its objects after the deletes.
    pub looked: bool,
}

impl Part<'_> {
    /// Whether it had no object left for another request before its time was
    /// over. If a stop came while the last requests waited for their answers,
    /// and these still came in that time, the stop is not the reason.
    pub fn ran_dry(&self, cancelled: bool, time: Option<Duration>) -> bool {
        let Tally {
            full,
            partial,
            failed,
            ..
        } = self.tally;
        let early = self.worked.zip(time).is_none_or(|(a, b)| a < b);
        match self.stop {
            Some(Stop::Exhausted) => true,
            Some(Stop::Cancelled) if cancelled && early => {
                full + partial + failed == self.batches.len()
            }
            _ => false,
        }
    }

    fn visit(
        &self,
        rows: Range<u64>,
        visit: impl FnMut(Record) -> Result<(), String>,
    ) -> Result<(), String> {
        let items = self.items.filter(|_| !rows.is_empty());
        items.map_or(Ok(()), |items| items.visit(rows, visit))
    }

    /// Whether a later step still has to delete the object. What a look at it
    /// found counts more than what the service said, also if a stop has kept
    /// the step from looking for all of them.
    fn keeps(&self, row: u64) -> bool {
        match self.marks.presence(row, Phase::After) {
            Presence::Absent => false,
            Presence::Present | Presence::Unresolved => true,
            Presence::Unseen => self.marks.fate(row) != Fate::Accepted,
        }
    }
}

/// The name of an object or a request by what it is about, as
/// `DeleteArtifacts` of v5 has it.
fn digest<'a>(objects: impl ExactSizeIterator<Item = &'a Record>) -> Digest {
    let mut digest = Context::new(&SHA256);
    digest.update(&(objects.len() as u32).to_be_bytes());
    let text = |digest: &mut Context, text: &str| {
        digest.update(&(text.len() as u32).to_be_bytes());
        digest.update(text.as_bytes());
    };
    for object in objects {
        text(&mut digest, &object.bucket);
        text(&mut digest, &object.key);
        digest.update(&object.size.to_be_bytes());
        text(&mut digest, &object.version);
    }
    digest.finish().as_ref().try_into().expect("32 bytes")
}

fn identity(kind: &str, digest: &Digest) -> String {
    format!("delete-{kind}-{}", hex::encode(digest))
}

fn outcome(fate: Fate) -> &'static str {
    match fate {
        Fate::Unattempted => "unattempted",
        Fate::Accepted => "accepted",
        Fate::Failed => "failed",
        Fate::Unresolved => "unresolved",
    }
}

fn presence(enabled: bool, presence: Presence) -> &'static str {
    match presence {
        _ if !enabled => "disabled",
        Presence::Unseen => "unattempted",
        Presence::Absent => "absent",
        Presence::Present => "present",
        Presence::Unresolved => "unresolved",
    }
}

/// What the service said about all objects of a request.
fn answer(end: &End<'_>, objects: usize) -> &'static str {
    match end {
        End::Answered(refused) if refused.is_empty() => "full_success",
        End::Answered(refused) if refused.len() < objects => "partial",
        End::Unresolved => "unresolved",
        _ => "failed",
    }
}

/// Where the rows of one kind go.
struct Rows {
    /// The file of an engine.
    own: Output,
    count: u64,
}

impl Rows {
    fn add(&mut self, line: &[u8]) -> Result<(), String> {
        self.count += 1;
        self.own.write_all(line).map_err(unwritten)
    }
}

fn unwritten(error: std::io::Error) -> String {
    format!("cannot write the delete evidence ({})", error.kind())
}

/// The digests of the lists that steps of this process have left, by their
/// directories. Files can also come from elsewhere.
static LEFT: Mutex<BTreeMap<PathBuf, String>> = Mutex::new(BTreeMap::new());

/// Whether a step of this process has published in `dir` what it left to
/// delete, and that is still the same.
pub fn has_left(dir: &Path) -> bool {
    let Some(left) = LEFT.lock().unwrap().get(dir).cloned() else {
        return false;
    };
    files::digest(&dir.join(format!("{RESIDUAL}.csv"))).is_ok_and(|digest| digest == left)
}

/// What a step that deletes leaves behind.
pub(crate) struct Evidence<'a> {
    pub dir: &'a Path,
    pub settings: &'a Settings,
    /// The list of them, which is in the directory already.
    pub selected: &'a Completion,
    pub rows: u64,
    /// What each engine did, unless it is lost. They took the objects in turn.
    pub parts: &'a [Option<Part<'a>>],
    pub reconciled: bool,
}

impl Evidence<'_> {
    /// Write the files of each engine, and those of the step if all engines are
    /// known. The last file says that all of them are complete.
    pub fn write(&self) -> Result<(), String> {
        let Self {
            dir,
            settings,
            selected,
            rows,
            parts,
            reconciled,
        } = *self;
        let create = |name: String, header: &str| {
            let mut out = Output::new(dir.join(name + ".csv")).map_err(|e| e.to_string())?;
            out.write_all(header.as_bytes()).map_err(unwritten)?;
            Ok::<_, String>(out)
        };
        let publish = |out: Output| out.finish().map_err(|e| e.to_string());
        let mut sorted = [(); 3].map(|()| Sorted::new(dir));
        let [requests, objects, checks] = &mut sorted;
        let sort = |all: &mut Sorted, digest: &Digest, line: &[u8]| {
            all.add(digest, line).map_err(|e| e.to_string())
        };
        let manifest = HEADER.join(",") + "\n";
        let mut counts = [0u64; 4];
        let mut line = Vec::new();
        for (i, part) in parts.iter().enumerate() {
            let Some(part) = part else { continue };
            let start = |name: &str, header: &str| {
                let own = create(format!("{name}.node-{i:03}"), header)?;
                Ok::<_, String>(Rows { own, count: 0 })
            };
            let mut own = [
                start(REQUESTS, REQUESTS_HEADER)?,
                start(OBJECTS, OBJECTS_HEADER)?,
                start(RESIDUAL, &manifest)?,
                start(VERIFICATION, VERIFICATION_HEADER)?,
            ];
            let [own_requests, own_objects, own_residual, own_checks] = &mut own;
            let mut object =
                |id: &str, index: u64, record: &Record, fate, kind: &str, error: &str| {
                    let digest = digest([record].into_iter());
                    line.clear();
                    let (target, index) = (identity("target", &digest), index.to_string());
                    let size = record.size.to_string();
                    let Record {
                        bucket,
                        key,
                        version,
                        ..
                    } = record;
                    write_record(
                        &mut line,
                        [
                            "1",
                            id,
                            &target,
                            &index,
                            bucket,
                            key,
                            &size,
                            version,
                            outcome(fate),
                            kind,
                            error,
                        ],
                    );
                    own_objects.add(&line)?;
                    sort(objects, &digest, &line)?;
                    Ok::<_, String>((digest, target))
                };
            if let Some(journal) = part.journal {
                let (mut records, mut line) = (Vec::new(), Vec::new());
                each(journal, part.batches, |entry, rows, _| {
                    records.clear();
                    part.visit(rows.clone(), |record| {
                        records.push(record);
                        Ok(())
                    })?;
                    let digest = digest(records.iter());
                    let id = identity("request", &digest);
                    line.clear();
                    writeln!(
                        line,
                        "1,{id},{id},{},{},{},{},{},{}",
                        records.len(),
                        answer(&entry.end, records.len()),
                        part.node,
                        entry.start,
                        entry.duration,
                        entry.latency
                    )
                    .map_err(unwritten)?;
                    own_requests.add(&line)?;
                    sort(requests, &digest, &line)?;
                    let fates = fates(&entry.end);
                    for ((index, record), (fate, kind, error)) in rows.zip(&records).zip(fates) {
                        object(&id, index, record, fate, kind, error)?;
                    }
                    Ok(())
                })?;
            }
            let mut line = Vec::new();
            let mut index = 0;
            part.visit(0..part.marks.len(), |record| {
                let fate = part.marks.fate(index);
                let (digest, target) = if fate == Fate::Unattempted {
                    object("", index, &record, fate, "none", "")?
                } else {
                    let digest = digest([&record].into_iter());
                    let target = identity("target", &digest);
                    (digest, target)
                };
                let found =
                    [Phase::Before, Phase::After].map(|phase| part.marks.presence(index, phase));
                let keep = part.keeps(index);
                let unclear = fate != Fate::Unattempted && found[1] == Presence::Unresolved;
                line.clear();
                if keep {
                    record.write(&mut line);
                    own_residual.add(&line)?;
                    line.clear();
                }
                let (size, place) = (record.size.to_string(), index.to_string());
                let flag = |flag: bool| if flag { "true" } else { "false" };
                write_record(
                    &mut line,
                    [
                        "1",
                        &target,
                        &place,
                        &record.bucket,
                        &record.key,
                        &size,
                        &record.version,
                        outcome(fate),
                        flag(settings.before),
                        presence(settings.before, found[0]),
                        flag(settings.after),
                        presence(settings.after, found[1]),
                        flag(keep && fate == Fate::Accepted),
                        flag(unclear),
                        flag(keep),
                    ],
                );
                own_checks.add(&line)?;
                sort(checks, &digest, &line)?;
                index += 1;
                Ok(())
            })?;
            for (sum, rows) in counts.iter_mut().zip(own) {
                *sum += rows.count;
                publish(rows.own)?;
            }
            let mut totals = create(format!("{TOTALS}.node-{i:03}"), TOTALS_HEADER)?;
            let row = settings.totals_row(&part.tally, part.marks.len(), reconciled);
            totals.write_all(row.as_bytes()).map_err(unwritten)?;
            publish(totals)?;
        }
        let Some(parts) = parts.iter().map(Option::as_ref).collect::<Option<Vec<_>>>() else {
            return Ok(());
        };
        let mut digests = Vec::new();
        let mut totals = create(TOTALS.into(), TOTALS_HEADER)?;
        let all =
            Tally::sum(parts.iter().map(|part| part.tally)).ok_or("impossible delete counts")?;
        let row = settings.totals_row(&all, rows, reconciled);
        totals.write_all(row.as_bytes()).map_err(unwritten)?;
        digests.push((TOTALS, publish(totals)?));
        let [requests, objects, checks] = sorted;
        for (name, header, rows) in [
            (REQUESTS, REQUESTS_HEADER, requests),
            (OBJECTS, OBJECTS_HEADER, objects),
            (VERIFICATION, VERIFICATION_HEADER, checks),
        ] {
            let mut out = create(name.into(), header)?;
            rows.write(&mut out).map_err(|e| e.to_string())?;
            digests.push((name, publish(out)?));
        }
        let checks = digests.pop();
        // In the order of the list, and not of the engines.
        let mut residual = create(RESIDUAL.into(), &manifest)?;
        let (mut row, n) = (0, parts.len() as u64);
        let list = spt_data::visit_manifest(&dir.join(SELECTION), None, |_, line| {
            // Another list can have more rows.
            if row < rows && parts[(row % n) as usize].keeps(row / n) {
                residual.write_all(line).map_err(unwritten)?;
            }
            row += 1;
            Ok(())
        })?;
        // A cleanup deletes what the residual has. So it may only name objects
        // of this step.
        (selected.matches(list.evidence()))
            .map_err(|_| format!("{SELECTION} is not the list of this step any more"))?;
        let left = publish(residual)?;
        digests.push((RESIDUAL, left.clone()));
        let mut digests: Vec<_> = (digests.into_iter())
            .map(|(name, digest)| (format!("{name}.csv"), digest))
            .collect();
        digests.push((SELECTION.into(), selected.sha256().into()));
        let record = Completion::path(&dir.join(SELECTION));
        let committed = hex::encode(aws_lc_rs::digest::digest(&SHA256, &selected.text()));
        let name = record.file_name().unwrap_or_default();
        digests.push((name.to_string_lossy().into(), committed));
        digests.extend(checks.map(|(name, digest)| (format!("{name}.csv"), digest)));
        let [request_rows, target_rows, residual_rows, verification_rows] = counts;
        let complete = Complete {
            version: 2,
            status: "complete",
            schema_version: "1",
            mode: settings.mode(),
            configured_batch_size: settings.batch,
            selection_order: "canonical",
            contributors: parts.iter().map(|part| part.node).collect(),
            request_rows,
            target_rows,
            residual_rows,
            verification_rows,
            sha256: Digests(digests),
        };
        let mut out = Output::new(dir.join(COMPLETE)).map_err(|e| e.to_string())?;
        serde_json::to_writer_pretty(&mut out, &complete).map_err(|e| unwritten(e.into()))?;
        out.write_all(b"\n").map_err(unwritten)?;
        publish(out)?;
        LEFT.lock().unwrap().insert(dir.into(), left);
        Ok(())
    }
}

/// The fields in the order of v5.
#[derive(Serialize)]
struct Complete<'a> {
    version: u32,
    status: &'static str,
    schema_version: &'static str,
    mode: &'static str,
    configured_batch_size: u64,
    selection_order: &'static str,
    contributors: Vec<&'a str>,
    request_rows: u64,
    target_rows: u64,
    residual_rows: u64,
    verification_rows: u64,
    sha256: Digests,
}

/// By the name of each file.
struct Digests(Vec<(String, String)>);

impl Serialize for Digests {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, digest) in &self.0 {
            map.serialize_entry(name, digest)?;
        }
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identities_are_those_of_v5() {
        let record = |key: &str, size| Record {
            bucket: "fixture".into(),
            key: key.into(),
            size,
            version: String::new(),
        };
        let records: Vec<_> = (3..7)
            .map(|i| record(&format!("a b/o0{i}"), 10 + i))
            .collect();
        let id = |objects: &[Record]| identity("request", &digest(objects.iter()));
        assert_eq!(
            id(&records[..3]),
            "delete-request-43e81b504f1318c65708e03bd1362b21085a5f82635a7192666da27dc4d07acd"
        );
        assert_eq!(
            id(&records[3..]),
            "delete-request-54c2111f3c57d04dff849c62f9585e0792b1699526218573e6df8feae4bf2cc9"
        );
        let version = Record {
            version: "v1".into(),
            ..records[3].clone()
        };
        assert_ne!(id(&[version]), id(&records[3..]));
    }

    #[test]
    fn every_object_of_a_request_has_an_end() {
        let of = |end: End<'_>, n: usize| {
            let fates: Vec<_> = fates(&end)
                .take(n)
                .map(|(fate, kind, _)| (fate, kind))
                .collect();
            (fates, answer(&end, n))
        };
        let (good, bad) = ((Fate::Accepted, "none"), (Fate::Failed, "operational"));
        let refused = |places: &[usize]| {
            let refused = places.iter().map(|place| (*place, "no".to_owned()));
            End::Answered(refused.collect::<Vec<_>>().into())
        };
        assert_eq!(of(refused(&[]), 2), (vec![good, good], "full_success"));
        assert_eq!(of(refused(&[1]), 3), (vec![good, bad, good], "partial"));
        assert_eq!(of(refused(&[0, 1]), 2), (vec![bad, bad], "failed"));
        assert_eq!(of(End::Failed("x".into()), 1), (vec![bad], "failed"));
        let broken = (vec![(Fate::Failed, "protocol")], "failed");
        assert_eq!(of(End::Broken("x".into()), 1), broken);
        let open = (vec![(Fate::Unresolved, "none")], "unresolved");
        assert_eq!(of(End::Unresolved, 1), open);
    }
}
