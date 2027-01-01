//! What the workers say of their uploads, each alone and all together.
use crate::driver::split::{LIFECYCLE, LIFECYCLE_HEADER, PARTS, PARTS_HEADER};
use spt_cluster::{fleet::Evidence, session::Artifact};
use spt_core::WorkerFile;
use spt_integrity::write_record;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Write},
    path::Path,
};

/// The column with the name of the worker.
const NODE: usize = 1;

/// The logs of the step, which begin with the first worker that has one.
pub(super) struct Uploads<'a> {
    dir: &'a Path,
    parts: Option<BufWriter<File>>,
    fates: Option<BufWriter<File>>,
}

fn create(dir: &Path, name: &str, header: &str) -> io::Result<BufWriter<File>> {
    let mut file = BufWriter::new(File::create_new(dir.join(name))?);
    file.write_all(header.as_bytes())?;
    Ok(file)
}

/// The rows after the header of a log, which has to be this one.
fn rows(file: File, header: &str) -> io::Result<BufReader<File>> {
    let mut rows = BufReader::new(file);
    let mut first = String::new();
    rows.read_line(&mut first)?;
    if first != header {
        return Err(io::Error::other("unknown log of uploads"));
    }
    Ok(rows)
}

impl<'a> Uploads<'a> {
    pub fn new(dir: &'a Path) -> Self {
        Self {
            dir,
            parts: None,
            fates: None,
        }
    }

    /// Add the logs of the worker at `index`, with this name.
    pub fn add(&mut self, index: usize, node: &str, evidence: &mut Evidence) -> io::Result<()> {
        if let Some(file) = evidence.files.remove(&Artifact::Multipart) {
            let mut rows = rows(file, PARTS_HEADER)?;
            let mut own = create(self.dir, &WorkerFile::Multipart.name(index), PARTS_HEADER)?;
            let all = match &mut self.parts {
                Some(all) => all,
                none => none.insert(create(self.dir, PARTS, PARTS_HEADER)?),
            };
            loop {
                let block = rows.fill_buf()?;
                if block.is_empty() {
                    break;
                }
                own.write_all(block)?;
                all.write_all(block)?;
                let n = block.len();
                rows.consume(n);
            }
            own.flush()?;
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

    pub fn finish(self) -> io::Result<()> {
        let mut logs = [self.parts, self.fates].into_iter().flatten();
        logs.try_for_each(|mut log| log.flush())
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
    fn a_step_has_the_uploads_of_all_workers() {
        let dir = tempfile::tempdir().unwrap();
        let mut uploads = Uploads::new(dir.path());
        let parts = ["INIT,/b/1,a\n", "INIT,/b/2,c\nABORT,/b/2,c\n"];
        let fate = |node, key| format!("now,{node},s,s3,b,{key},id,completed,false,,\n");
        for (i, rows) in parts.iter().enumerate() {
            let fates = format!("{LIFECYCLE_HEADER}{}", fate("local", "\"k,1\""));
            let mut evidence = evidence(&[
                (Artifact::Multipart, &format!("{PARTS_HEADER}{rows}")),
                (Artifact::MultipartLifecycle, &fates),
            ]);
            uploads.add(2 * i, &format!("n{i}"), &mut evidence).unwrap();
            assert!(evidence.files.is_empty());
        }
        // This one had nothing to store.
        uploads.add(1, "idle", &mut evidence(&[])).unwrap();
        uploads.finish().unwrap();
        let read = |name: &str| fs::read_to_string(dir.path().join(name)).unwrap();
        assert_eq!(read(PARTS), format!("{PARTS_HEADER}{}", parts.concat()));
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
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 6);
        let mut other = evidence(&[(Artifact::Multipart, "a,b\n")]);
        assert!(Uploads::new(dir.path()).add(3, "n", &mut other).is_err());
    }
}
