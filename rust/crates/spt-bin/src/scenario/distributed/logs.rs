//! What the workers say of their uploads and, if somebody wants that, of each
//! request and operation, each alone and all together.
use crate::driver::split::{LIFECYCLE, LIFECYCLE_HEADER, PARTS, PARTS_HEADER};
use spt_cluster::{fleet::Evidence, session::Artifact};
use spt_core::{
    WorkerFile,
    trace::{TIMING, TRACE},
};
use spt_integrity::write_record;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Write},
    path::Path,
};

/// The column with the name of the worker.
const NODE: usize = 1;

/// Those in which a worker has no name: what it sent, both names, and the header.
const PLAIN: [(Artifact, WorkerFile, &str, &str); 3] = [
    (
        Artifact::Multipart,
        WorkerFile::Multipart,
        PARTS,
        PARTS_HEADER,
    ),
    (Artifact::OpTrace, WorkerFile::OpTrace, TRACE, ""),
    (Artifact::Timing, WorkerFile::Timing, TIMING, ""),
];

/// The logs of the step, which begin with the first worker that has one.
pub(super) struct Logs<'a> {
    dir: &'a Path,
    /// Without a file once it did not take all rows.
    plain: [Option<Option<BufWriter<File>>>; PLAIN.len()],
    fates: Option<BufWriter<File>>,
    /// Whether rows of a trace are missing. The other logs have to be whole,
    /// because they say what became of the uploads.
    lost: bool,
}

fn create(dir: &Path, name: &str, header: &str) -> io::Result<BufWriter<File>> {
    let mut file = BufWriter::new(File::create_new(dir.join(name))?);
    file.write_all(header.as_bytes())?;
    Ok(file)
}

/// Write `rows` to both, or to the one that takes them if the other does not.
fn copy(
    mut rows: impl BufRead,
    outs: &mut [io::Result<&mut BufWriter<File>>; 2],
) -> io::Result<()> {
    loop {
        let block = rows.fill_buf()?;
        let n = block.len();
        for place in outs.iter_mut() {
            if let Ok(out) = place
                && let Err(reason) = match n {
                    0 => out.flush(),
                    _ => out.write_all(block),
                }
            {
                *place = Err(reason);
            }
        }
        if n == 0 {
            return Ok(());
        }
        rows.consume(n);
    }
}

/// The rows after the header of a log, which has to be this one.
fn rows(file: File, header: &str) -> io::Result<BufReader<File>> {
    let mut rows = BufReader::new(file);
    let mut first = String::new();
    if !header.is_empty() {
        rows.read_line(&mut first)?;
    }
    if first != header {
        return Err(io::Error::other("unknown log of uploads"));
    }
    Ok(rows)
}

impl<'a> Logs<'a> {
    pub fn new(dir: &'a Path) -> Self {
        Self {
            dir,
            plain: Default::default(),
            fates: None,
            lost: false,
        }
    }

    /// Add the logs of the worker at `index`, with this name.
    pub fn add(&mut self, index: usize, node: &str, evidence: &mut Evidence) -> io::Result<()> {
        for ((kind, own, name, header), log) in PLAIN.into_iter().zip(&mut self.plain) {
            let Some(file) = evidence.files.remove(&kind) else {
                continue;
            };
            let rows = rows(file, header)?;
            let mut own = create(self.dir, &own.name(index), header)?;
            let all = match log {
                Some(all) => all,
                none => none.insert(create(self.dir, name, header).map(Some)?),
            };
            let ended = || io::Error::other("the log has ended");
            let mut outs = [Ok(&mut own), all.as_mut().ok_or_else(ended)];
            copy(rows, &mut outs)?;
            let [own, whole] = outs.map(|out| out.map(drop));
            if kind == Artifact::Multipart {
                own.and(whole)?;
                continue;
            }
            self.lost |= own.is_err() || whole.is_err();
            if whole.is_err() {
                // What comes after a gap would look as if it were all.
                *all = None;
            }
        }
        if let Some(file) = evidence.files.remove(&Artifact::MultipartLifecycle) {
            let mut rows = csv::ReaderBuilder::new()
                .has_headers(false)
                .from_reader(rows(file, LIFECYCLE_HEADER)?);
            let name = WorkerFile::MultipartLifecycle.name(index);
            let mut own = create(self.dir, &name, LIFECYCLE_HEADER)?;
            let all = match &mut self.fates {
                Some(all) => all,
                none => none.insert(create(self.dir, LIFECYCLE, LIFECYCLE_HEADER)?),
            };
            let mut line = Vec::new();
            for row in rows.records() {
                let row = row.map_err(io::Error::other)?;
                let cells = || row.iter().enumerate();
                line.clear();
                write_record(&mut line, cells().map(|(_, cell)| cell));
                own.write_all(&line)?;
                line.clear();
                let named = |(i, cell)| if i == NODE { node } else { cell };
                write_record(&mut line, cells().map(named));
                all.write_all(&line)?;
            }
            own.flush()?;
        }
        Ok(())
    }

    /// Whether rows of a trace are missing.
    pub fn finish(self) -> io::Result<bool> {
        if let Some(mut fates) = self.fates {
            fates.flush()?;
        }
        Ok(self.lost)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, fs, io::Seek};

    fn evidence(files: &[(Artifact, &str)]) -> Evidence {
        let file = |text: &str| {
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(text.as_bytes()).unwrap();
            file.rewind().unwrap();
            file
        };
        let files = files.iter().map(|(kind, text)| (*kind, file(text)));
        Evidence {
            success: true,
            files: files.collect::<BTreeMap<_, _>>(),
        }
    }

    #[test]
    fn a_step_has_the_logs_of_all_workers() {
        let dir = tempfile::tempdir().unwrap();
        let mut logs = Logs::new(dir.path());
        let parts = ["INIT,/b/1,a\n", "INIT,/b/2,c\nABORT,/b/2,c\n"];
        let fate = |node, key| format!("now,{node},s,s3,b,{key},id,completed,false,,\n");
        for (i, rows) in parts.iter().enumerate() {
            let fates = format!("{LIFECYCLE_HEADER}{}", fate("local", "\"k,1\""));
            let mut evidence = evidence(&[
                (Artifact::Multipart, &format!("{PARTS_HEADER}{rows}")),
                (Artifact::MultipartLifecycle, &fates),
                (Artifact::OpTrace, rows),
            ]);
            logs.add(2 * i, &format!("n{i}"), &mut evidence).unwrap();
            assert!(evidence.files.is_empty());
        }
        // This one had nothing to store.
        logs.add(1, "idle", &mut evidence(&[])).unwrap();
        logs.finish().unwrap();
        let read = |name: &str| fs::read_to_string(dir.path().join(name)).unwrap();
        assert_eq!(read(PARTS), format!("{PARTS_HEADER}{}", parts.concat()));
        assert_eq!(read(TRACE), parts.concat());
        assert_eq!(read("op.trace.node-002.csv"), parts[1]);
        assert_eq!(
            read("parts.upload.node-002.csv"),
            format!("{PARTS_HEADER}{}", parts[1])
        );
        assert_eq!(
            read(LIFECYCLE),
            [
                LIFECYCLE_HEADER,
                &fate("n0", "\"k,1\""),
                &fate("n1", "\"k,1\"")
            ]
            .concat()
        );
        assert_eq!(
            read("multipart.lifecycle.node-000.csv"),
            format!("{LIFECYCLE_HEADER}{}", fate("local", "\"k,1\""))
        );
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 9);
        let mut other = evidence(&[(Artifact::Multipart, "a,b\n")]);
        assert!(Logs::new(dir.path()).add(3, "n", &mut other).is_err());
    }
}
