//! The rows of `op.trace.csv`, one for each request of a step that asks for
//! them with `output.metrics.trace.persist`. The columns are those of v5, which
//! writes no line with their names. With `output.metrics.timing.persist`, another
//! file has the time of each operation that succeeded.
use crate::OpType;
use std::{
    fmt::Write as _,
    fs::File,
    io::{BufWriter, Write},
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

/// In the directory of the step.
pub const TRACE: &str = "op.trace.csv";
pub const TIMING: &str = "timing.metrics.log";

/// How a request ended, as v5 names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Succeeded,
    /// The connection failed, or nobody answered in time.
    Io,
    /// The service says that it waited too long for something.
    Timeout,
    Unknown,
    Auth,
    Client,
    Corrupt,
    NotFound,
    Service,
    Space,
}

impl Status {
    /// Of an answer whose status code says it all.
    pub fn of(code: u16) -> Self {
        match code {
            200..300 => Self::Succeeded,
            401 | 403 => Self::Auth,
            404 => Self::NotFound,
            504 => Self::Timeout,
            507 => Self::Space,
            413 | 414 | 500..600 => Self::Service,
            100..500 => Self::Client,
            _ => Self::Unknown,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Succeeded => "SUCC",
            Self::Io => "FAIL_IO",
            Self::Timeout => "FAIL_TIMEOUT",
            Self::Unknown => "FAIL_UNKNOWN",
            Self::Auth => "RESP_FAIL_AUTH",
            Self::Client => "RESP_FAIL_CLIENT",
            Self::Corrupt => "RESP_FAIL_CORRUPT",
            Self::NotFound => "RESP_FAIL_NOT_FOUND",
            Self::Service => "RESP_FAIL_SVC",
            Self::Space => "RESP_FAIL_SPACE",
        }
    }
}

/// One request, or an operation without any. What is `None` has an empty column.
#[derive(Clone, Copy, Debug)]
pub struct Row<'a> {
    /// The address and port of an endpoint, or nothing if SPT does not choose it.
    pub node: &'a str,
    pub path: &'a str,
    pub op: OpType,
    pub status: Status,
    /// If it began, and how many microseconds it took if it also ended.
    pub start: Option<Instant>,
    pub duration: Option<u64>,
    /// How long the request waited for its answer, and for the data in it.
    pub latency: u64,
    pub data_latency: u64,
    pub size: Option<u64>,
}

impl Row<'_> {
    /// An operation that had no request, or of which nobody knows more.
    pub fn plain(op: OpType, path: &str) -> Row<'_> {
        Row {
            node: "",
            path,
            op,
            status: Status::Succeeded,
            start: None,
            duration: None,
            latency: 0,
            data_latency: 0,
            size: Some(0),
        }
    }
}

/// What all lanes of a step write their lines to. It exists before the directory
/// of the step does.
pub struct Trace {
    /// The same moment on both clocks, so that no change of the time of day gets
    /// into the rows.
    began: (Instant, u64),
    out: Mutex<Option<BufWriter<File>>>,
    /// Some lines are missing.
    failed: AtomicBool,
}

impl Default for Trace {
    fn default() -> Self {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = now.map_or(0, |now| now.as_micros() as u64);
        Self {
            began: (Instant::now(), now),
            out: Mutex::default(),
            failed: AtomicBool::new(false),
        }
    }
}

impl Trace {
    /// Write the rows from now on to `file`.
    pub fn open(&self, file: File) {
        *self.out.lock().unwrap() = Some(BufWriter::with_capacity(1 << 16, file));
    }

    /// Microseconds since 1970.
    fn at(&self, moment: Instant) -> u64 {
        let (began, at) = self.began;
        match moment.checked_duration_since(began) {
            Some(later) => at.saturating_add(later.as_micros() as u64),
            None => at.saturating_sub(began.duration_since(moment).as_micros() as u64),
        }
    }

    pub fn write(&self, row: Row<'_>) {
        let mut line = String::with_capacity(160);
        line.push_str(row.node);
        line.push(',');
        // As in v5, nothing stands for a comma.
        let end = row.path.find([',', '\r', '\n']);
        let path = &row.path[..end.unwrap_or(row.path.len())];
        if path.starts_with('"') {
            // It would begin a column that does not end where the path does.
            let _ = write!(line, "\"{}\"", path.replace('"', "\"\""));
        } else {
            line.push_str(path);
        }
        let _ = write!(line, ",{},{},", row.op.as_str(), row.status.name());
        let latency = Some(row.latency);
        // v5 leaves out those that cannot be.
        let most = row.duration.unwrap_or_default();
        let columns = [
            row.start.map(|start| self.at(start)),
            row.duration,
            latency.filter(|latency| (1..=most).contains(latency)),
            Some(row.data_latency).filter(|latency| (1..most).contains(latency)),
            row.size,
        ];
        for (i, value) in columns.into_iter().enumerate() {
            if i > 0 {
                line.push(',');
            }
            if let Some(value) = value {
                let _ = write!(line, "{value}");
            }
        }
        line.push('\n');
        self.append(&line);
    }

    /// An operation that took so many microseconds and waited for the answer this
    /// long.
    pub fn time(&self, latency: u64, duration: u64) {
        self.append(&format!("{latency} {duration}\n"));
    }

    fn append(&self, line: &str) {
        let mut out = self.out.lock().unwrap();
        let written = out
            .as_mut()
            .is_some_and(|out| out.write_all(line.as_bytes()).is_ok());
        if !written {
            self.failed.store(true, Relaxed);
        }
    }

    /// Whether the file has all lines up to now.
    pub fn is_whole(&self) -> bool {
        let mut out = self.out.lock().unwrap();
        if out.as_mut().is_some_and(|out| out.flush().is_err()) {
            self.failed.store(true, Relaxed);
        }
        !self.failed.load(Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, time::Duration};

    #[test]
    fn rows_have_the_columns_of_v5() {
        let path = std::env::temp_dir().join(format!("spt-trace-{}", std::process::id()));
        let trace = Trace::default();
        trace.open(File::create(&path).unwrap());
        let row = Row {
            node: "192.0.2.1:9000",
            start: Some(trace.began.0 + Duration::from_micros(7)),
            duration: Some(50),
            latency: 50,
            data_latency: 50,
            size: Some(10),
            ..Row::plain(OpType::Read, "/b/a b,c")
        };
        trace.write(row);
        trace.write(Row {
            latency: 20,
            data_latency: 30,
            status: Status::of(404),
            size: None,
            ..row
        });
        trace.write(Row::plain(OpType::Noop, "/b/\u{fc}\""));
        trace.write(Row::plain(OpType::Noop, "\"a\"b"));
        assert!(trace.is_whole());
        let start = trace.began.1 + 7;
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            format!(
                "192.0.2.1:9000,/b/a b,READ,SUCC,{start},50,50,,10\n\
                 192.0.2.1:9000,/b/a b,READ,RESP_FAIL_NOT_FOUND,{start},50,20,30,\n\
                 ,/b/\u{fc}\",NOOP,SUCC,,,,,0\n\
                 ,\"\"\"a\"\"b\",NOOP,SUCC,,,,,0\n"
            )
        );
        fs::remove_file(path).unwrap();
        // A row without a file is missing.
        let trace = Trace::default();
        assert!(trace.is_whole());
        trace.write(row);
        assert!(!trace.is_whole());
    }

    #[test]
    fn a_status_code_says_what_went_wrong() {
        for (code, name) in [
            (204, "SUCC"),
            (301, "RESP_FAIL_CLIENT"),
            (403, "RESP_FAIL_AUTH"),
            (412, "RESP_FAIL_CLIENT"),
            (413, "RESP_FAIL_SVC"),
            (500, "RESP_FAIL_SVC"),
            (504, "FAIL_TIMEOUT"),
            (507, "RESP_FAIL_SPACE"),
            (600, "FAIL_UNKNOWN"),
        ] {
            assert_eq!(Status::of(code).name(), name, "{code}");
        }
    }
}
