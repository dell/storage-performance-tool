//! What a step says of its uploads: a row for each request in
//! `parts.upload.csv`, and with integrity metadata the fate of each upload in
//! `multipart.lifecycle.csv`. The files have the columns of v5.
use super::board::{Object, Timing};
use crate::{artifacts, driver::integrity::Identity};
use spt_core::redaction::is_disruptive;
use spt_driver_s3::{
    RequestError,
    multipart::{Receipt, Refusal, Reply},
};
use spt_integrity::write_record;
use std::{
    borrow::Cow,
    collections::BTreeSet,
    fs::File,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::SystemTime,
};

pub(crate) const PARTS: &str = "parts.upload.csv";
pub(crate) const LIFECYCLE: &str = "multipart.lifecycle.csv";

pub(crate) const PARTS_HEADER: &str =
    "Phase,ItemPath,UploadId,PartNumber,StartTs,Duration[us],Latency[us],Bytes\n";
pub(crate) const LIFECYCLE_HEADER: &str =
    "timestamp,node,step,driver,bucket,key,upload_id,state,abort_attempted,abort_succeeded,error\n";

/// Which class of v5 says the same.
const SOURCE: &str = "S3ResponseHandler";
/// How many codes of refused uploads a log names.
const MOST_CODES: usize = 16;
/// How many uploads that may still be open a log names.
const MOST_OPEN: u64 = 100;
/// How much of an error a row has.
const MOST_TEXT: usize = 1024;

/// What became of an upload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fate {
    Completed,
    /// Something failed. Whether the target has dropped the upload after that.
    Failed {
        dropped: bool,
    },
    /// Likewise, as the step has stopped before the upload was complete.
    Stopped {
        dropped: bool,
    },
    /// Nobody has asked the target to drop it when the step ended.
    Left {
        failed: bool,
    },
}

impl Fate {
    /// That of an upload for which an abort was sent, because the step `stops`
    /// or because something failed.
    pub fn aborted(stops: bool, dropped: bool) -> Self {
        match stops {
            true => Self::Stopped { dropped },
            false => Self::Failed { dropped },
        }
    }

    /// Its name, and whether an abort was sent and has succeeded.
    fn cells(self) -> [&'static str; 3] {
        let of = |aborted, orphaned, dropped| match dropped {
            true => [aborted, "true", "true"],
            false => [orphaned, "true", "false"],
        };
        match self {
            Self::Completed => ["completed", "false", ""],
            Self::Failed { dropped } => of("failed_aborted", "failed_orphaned", dropped),
            Self::Stopped { dropped } => of("stop_aborted", "stop_orphaned", dropped),
            Self::Left { failed: true } => ["failed_orphaned", "false", ""],
            Self::Left { failed: false } => ["stop_orphaned", "false", ""],
        }
    }
}

/// A file that several loads of a step can write, a line at a time.
struct Lines(BufWriter<File>);

impl Lines {
    /// The first load that has something to say creates it.
    fn open(path: &Path) -> io::Result<Self> {
        static OPENS: Mutex<()> = Mutex::new(());
        let _one = OPENS.lock().unwrap();
        let mut file = File::options().append(true).create(true).open(path)?;
        if file.metadata()?.len() == 0 {
            file.write_all(PARTS_HEADER.as_bytes())?;
        }
        Ok(Self(BufWriter::with_capacity(64 << 10, file)))
    }

    /// Lines are never cut at the end of the buffer, as others may be next.
    fn add(&mut self, lines: &[u8]) -> io::Result<()> {
        if self.0.buffer().len() + lines.len() > self.0.capacity() {
            self.0.flush()?;
        }
        self.0.write_all(lines)
    }
}

pub(super) struct Journal {
    dir: PathBuf,
    id: String,
    parts: Mutex<Option<Lines>>,
    fates: Option<(Mutex<BufWriter<File>>, Identity)>,
    /// What the log of the step has already.
    no_upload: AtomicBool,
    no_etag: AtomicBool,
    codes: Mutex<BTreeSet<String>>,
    /// Requests that were sent again, and the first reason.
    again: AtomicU64,
    reason: Mutex<Option<RequestError>>,
    /// Uploads that may still be open.
    open: AtomicU64,
}

impl Journal {
    /// `identity` is that of a step with integrity metadata.
    pub fn new(dir: &Path, id: &str, identity: Option<Identity>) -> io::Result<Self> {
        let fates = identity.map(|identity| {
            let mut file = BufWriter::new(File::create_new(dir.join(LIFECYCLE))?);
            file.write_all(LIFECYCLE_HEADER.as_bytes())?;
            Ok::<_, io::Error>((Mutex::new(file), identity))
        });
        Ok(Self {
            dir: dir.to_owned(),
            id: id.to_owned(),
            parts: Mutex::default(),
            fates: fates.transpose()?,
            no_upload: AtomicBool::new(false),
            no_etag: AtomicBool::new(false),
            codes: Mutex::default(),
            again: AtomicU64::new(0),
            reason: Mutex::default(),
            open: AtomicU64::new(0),
        })
    }

    fn rows<'a>(
        &self,
        object: &Object,
        version: &str,
        upload: &str,
        rows: impl Iterator<Item = (&'a str, Option<u32>, &'a Timing)>,
    ) -> io::Result<()> {
        let mut lines = Vec::new();
        let path = match version {
            "" => Cow::Borrowed(&*object.path),
            version => Cow::Owned(format!("{}~{version}", object.path)),
        };
        for (phase, part, timing) in rows {
            let number = part.map_or("-1".into(), |part| (part + 1).to_string());
            let bytes = part.map_or(0, |part| object.span(part).1);
            let [start, duration, latency, bytes] =
                [timing.start, timing.duration, timing.latency, bytes].map(|n| n.to_string());
            let row = [
                phase, &path, upload, &number, &start, &duration, &latency, &bytes,
            ];
            write_record(&mut lines, row);
        }
        let mut file = self.parts.lock().unwrap();
        if file.is_none() {
            *file = Some(Lines::open(&self.dir.join(PARTS))?);
        }
        file.as_mut().expect("an open file").add(&lines)
    }

    /// An upload has started.
    pub fn started(&self, object: &Object, upload: &str, timing: &Timing) -> io::Result<()> {
        self.rows(object, "", upload, [("INIT", None, timing)].into_iter())
    }

    /// Somebody has put the parts together, or at least tried to. Without a
    /// connection, that has no `timing`. As in v5, the rows have the `version`
    /// of the object if the step works with them.
    pub fn completed(
        &self,
        object: &Object,
        version: &str,
        upload: &str,
        parts: &[(Receipt, Timing)],
        timing: Option<&Timing>,
    ) -> io::Result<()> {
        let parts = (0..).zip(parts);
        let parts = parts.map(|(part, (_, timing))| ("PART", Some(part), timing));
        let rows = parts.chain(timing.map(|timing| ("COMPLETE", None, timing)));
        self.rows(object, version, upload, rows)
    }

    pub fn aborted(&self, object: &Object, upload: &str, timing: &Timing) -> io::Result<()> {
        self.rows(object, "", upload, [("ABORT", None, timing)].into_iter())
    }

    /// Nothing happens to the upload any more.
    pub fn end(&self, object: &Object, upload: &str, fate: Fate, error: &str) -> io::Result<()> {
        let Some((file, identity)) = &self.fates else {
            return Ok(());
        };
        let now = spt_core::format_spt_iso8601_utc(SystemTime::now()).replace(',', ".") + "Z";
        let path = object.path.strip_prefix('/').unwrap_or(&object.path);
        let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
        let plain = |c: char| if c.is_control() { ' ' } else { c };
        let error: String = error.chars().take(MOST_TEXT).map(plain).collect();
        let [state, tried, dropped] = fate.cells();
        let mut line = Vec::new();
        let row = [
            &*now,
            &identity.node,
            &identity.step,
            &identity.driver,
            bucket,
            key,
            upload,
            state,
            tried,
            dropped,
            &error,
        ];
        write_record(&mut line, row);
        file.lock().unwrap().write_all(&line)
    }

    fn warn(&self, text: &str) -> io::Result<()> {
        let line = ("WARN", format!("{}: {text}", self.id));
        artifacts::log(&self.dir, "errors.log", SOURCE, [line])
    }

    /// The answer to the start of an upload does not name it.
    pub fn unnamed(&self, object: &Object, reply: &Reply) -> io::Result<()> {
        if self.no_upload.swap(true, Relaxed) {
            return Ok(());
        }
        let line = readable(&reply.beginning());
        let line = match line.trim() {
            "" => "(missing)",
            line => line,
        };
        self.warn(&format!(
            "Upload id not found in the multipart initiation response for {}, which starts: {line} (logged once per step)",
            object.path
        ))
    }

    /// The answer about a part has no ETag.
    pub fn untagged(&self, object: &Object, part: u32, there: bool) -> io::Result<()> {
        if self.no_etag.swap(true, Relaxed) {
            return Ok(());
        }
        let number = part + 1;
        let tag = if there { "(empty)" } else { "(missing)" };
        self.warn(&format!(
            "ETag not found in the multipart part upload response for {} (part number {number}, ETag header: {tag}) (logged once per step)",
            object.path
        ))
    }

    /// An upload was not put together although the status was good.
    pub fn refused(&self, object: &Object, refusal: &Refusal) -> io::Result<()> {
        let last = {
            let mut codes = self.codes.lock().unwrap();
            if codes.len() == MOST_CODES || !codes.insert(refusal.code.clone()) {
                return Ok(());
            }
            codes.len() == MOST_CODES
        };
        let more = if last {
            ", no further codes are logged"
        } else {
            ""
        };
        self.warn(&format!(
            "multipart completion of {} answered 2xx with S3 error code {}, so the upload has failed and is aborted (logged once per code{more})",
            object.path, refusal.code
        ))
    }

    /// Nobody will do anything about an upload that the target may still have.
    /// Its ID is not always known.
    pub fn open(&self, object: &Object, upload: Option<&str>, why: &str) -> io::Result<()> {
        if self.open.fetch_add(1, Relaxed) >= MOST_OPEN {
            return Ok(());
        }
        let path = &object.path;
        let upload = match upload {
            Some(id) => format!("the upload {} of {path}", readable(id)),
            None => format!("an upload of {path}, whose ID is not known,"),
        };
        self.warn(&format!("{upload} may still be open: {why}"))
    }

    /// A request for a part has failed, and another one follows.
    pub fn repeats(&self, reason: RequestError) {
        self.again.fetch_add(1, Relaxed);
        self.reason.lock().unwrap().get_or_insert(reason);
    }

    /// All lanes have ended.
    pub fn finish(&self) -> io::Result<()> {
        if let Some(lines) = &mut *self.parts.lock().unwrap() {
            lines.0.flush()?;
        }
        if let Some((file, _)) = &self.fates {
            file.lock().unwrap().flush()?;
        }
        if let Some(reason) = &*self.reason.lock().unwrap() {
            let again = self.again.load(Relaxed);
            self.warn(&format!(
                "{again} requests for parts of objects failed and were repeated. The first one failed with: {reason}"
            ))?;
        }
        let open = self.open.load(Relaxed);
        if open > MOST_OPEN {
            self.warn(&format!(
                "{open} uploads may still be open, of which this log names {MOST_OPEN}"
            ))?;
        }
        Ok(())
    }
}

/// A text of the target without what could disturb a log.
fn readable(text: &str) -> String {
    let plain = |c| if is_disruptive(c) { ' ' } else { c };
    text.chars().map(plain).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(path: &str) -> Object {
        Object {
            index: 1,
            row: 1,
            choice: None,
            path: path.into(),
            version: String::new(),
            size: 25,
            part: 10,
            creates: true,
        }
    }

    fn timing(start: u64) -> Timing {
        Timing {
            start,
            duration: 20,
            latency: 10,
        }
    }

    fn read(dir: &Path, name: &str) -> String {
        std::fs::read_to_string(dir.join(name)).unwrap()
    }

    #[test]
    fn several_loads_can_log_their_uploads() {
        let dir = tempfile::tempdir().unwrap();
        let all = ["a", "b"].map(|id| Journal::new(dir.path(), id, None).unwrap());
        assert!(!dir.path().join(PARTS).exists());
        for journal in &all {
            let (object, parts) = (object("/b/a,b"), [1, 2, 3].map(timing));
            let parts = parts.map(|timing| (Receipt::default(), timing));
            journal.started(&object, "id", &timing(0)).unwrap();
            let done = journal.completed(&object, "v1", "id", &parts, Some(&timing(4)));
            done.unwrap();
            journal.aborted(&object, "id", &timing(5)).unwrap();
            // It is not in a step without integrity metadata.
            journal.end(&object, "id", Fate::Completed, "").unwrap();
        }
        all.iter().for_each(|journal| journal.finish().unwrap());
        let one = "INIT,\"/b/a,b\",id,-1,0,20,10,0\n\
                   PART,\"/b/a,b~v1\",id,1,1,20,10,10\n\
                   PART,\"/b/a,b~v1\",id,2,2,20,10,10\n\
                   PART,\"/b/a,b~v1\",id,3,3,20,10,5\n\
                   COMPLETE,\"/b/a,b~v1\",id,-1,4,20,10,0\n\
                   ABORT,\"/b/a,b\",id,-1,5,20,10,0\n";
        assert_eq!(read(dir.path(), PARTS), format!("{PARTS_HEADER}{one}{one}"));
        assert!(!dir.path().join(LIFECYCLE).exists());
    }

    #[test]
    fn each_upload_has_a_fate() {
        let dir = tempfile::tempdir().unwrap();
        let identity = Identity {
            node: "n".into(),
            step: "s".into(),
            driver: "s3".into(),
        };
        let journal = Journal::new(dir.path(), "s", Some(identity)).unwrap();
        let long = format!("a\nb{}", "é".repeat(2000));
        for (fate, error) in [
            (Fate::Completed, ""),
            (Fate::Failed { dropped: true }, "HTTP 500"),
            (Fate::Failed { dropped: false }, &long),
            (Fate::Stopped { dropped: true }, "x"),
            (Fate::Stopped { dropped: false }, "x"),
            (Fate::Left { failed: false }, "x"),
            (Fate::Left { failed: true }, "x"),
        ] {
            journal.end(&object("/b/k/1"), "id", fate, error).unwrap();
        }
        journal.finish().unwrap();
        let text = read(dir.path(), LIFECYCLE);
        let (header, rows) = text.split_once('\n').unwrap();
        assert_eq!(format!("{header}\n"), LIFECYCLE_HEADER);
        let long = format!("a b{}", "é".repeat(1021));
        let ends = [
            "completed,false,,",
            "failed_aborted,true,true,HTTP 500",
            &format!("failed_orphaned,true,false,{long}"),
            "stop_aborted,true,true,x",
            "stop_orphaned,true,false,x",
            "stop_orphaned,false,,x",
            "failed_orphaned,false,,x",
        ];
        let rows: Vec<_> = rows
            .lines()
            .map(|row| row.split_once(',').unwrap())
            .collect();
        assert_eq!(rows.len(), ends.len());
        for ((time, rest), end) in rows.into_iter().zip(ends) {
            assert!(time.ends_with('Z') && time.contains('.'), "{time}");
            assert_eq!(rest, format!("n,s,s3,b,k/1,id,{end}"));
        }
    }

    #[test]
    fn the_same_trouble_is_logged_once() {
        let dir = tempfile::tempdir().unwrap();
        File::create(dir.path().join("errors.log")).unwrap();
        let journal = Journal::new(dir.path(), "s", None).unwrap();
        let object = object("/b/k");
        for i in 0..40 {
            journal.untagged(&object, 1, i > 0).unwrap();
            journal.unnamed(&object, &Reply::default()).unwrap();
            let code = format!("Code{}", i / 2);
            let refusal = Refusal { code, passes: true };
            journal.refused(&object, &refusal).unwrap();
            journal.repeats(RequestError::Http(500 + i));
        }
        journal.finish().unwrap();
        let text = read(dir.path(), "errors.log");
        assert!(!text.contains("open"), "{text}");
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2 + MOST_CODES + 1, "{text}");
        assert!(lines[0].contains("part number 2, ETag header: (missing)"));
        assert!(lines[1].contains("starts: (missing) (logged"));
        assert!(lines[2].contains("Code0") && lines[2].ends_with("(logged once per code)"));
        assert!(
            lines[17].contains("Code15") && lines[17].ends_with("no further codes are logged)")
        );
        assert!(lines[18].contains("40 requests") && lines[18].ends_with("HTTP 500"));
    }

    #[test]
    fn uploads_that_may_be_open_are_named() {
        let dir = tempfile::tempdir().unwrap();
        File::create(dir.path().join("errors.log")).unwrap();
        let journal = Journal::new(dir.path(), "s", None).unwrap();
        let object = object("/b/k");
        journal.open(&object, Some("a\nb"), "HTTP 500").unwrap();
        (0..MOST_OPEN).for_each(|_| journal.open(&object, None, "x").unwrap());
        journal.finish().unwrap();
        let text = read(dir.path(), "errors.log");
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), MOST_OPEN as usize + 1, "{text}");
        assert!(lines[0].ends_with("s: the upload a b of /b/k may still be open: HTTP 500"));
        let unknown = "an upload of /b/k, whose ID is not known, may still be open: x";
        assert!(lines[1].ends_with(unknown), "{}", lines[1]);
        assert!(lines[100].contains("101 uploads may still be open, of which this log names 100"));
    }
}
