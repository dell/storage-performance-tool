//! Benchmarks of S3 Tables: appending to an Iceberg table, having the service
//! merge its files, and its catalog. The data files and the metadata are
//! ordinary objects of S3, and only what makes them a table is not.
mod catalog;
mod compact;
mod evidence;
mod manifest;
mod rows;
mod settings;
mod table;
mod write;

pub use evidence::Evidence;
pub use settings::{Mode, Settings};

use serde_json::Value;
use spt_driver_s3::{Client, ClientConfig, Note, RequestError};
use std::{
    fmt,
    sync::{
        Arc, Mutex, OnceLock, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};
use tokio::sync::OnceCell;

/// How many messages about its compactions a step has.
const NOTES: usize = 1000;

/// Why an operation has failed, for the log of the step.
#[derive(Clone, Debug)]
pub struct Error {
    text: String,
    /// Nobody knows whether the service did what the request was for.
    doubt: bool,
}

impl Error {
    fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            doubt: false,
        }
    }

    fn status(name: &str, status: u16) -> Self {
        Self::request(name, RequestError::Http(status))
    }

    fn request(name: &str, reason: RequestError) -> Self {
        Self {
            text: format!("{name}: {reason}"),
            doubt: matches!(reason, RequestError::Transport | RequestError::Http(500..)),
        }
    }

    fn leaves_doubt(&self) -> bool {
        self.doubt
    }

    fn with(self, more: &str) -> Self {
        let text = format!("{}{more}", self.text);
        Self { text, ..self }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

/// What the lanes of a step share.
pub struct Tables {
    settings: Settings,
    /// For the requests about tables, and for those about their files.
    control: ClientConfig,
    files: ClientConfig,
    arn: OnceCell<String>,
    /// Below it are the files of the table that the step has begun with.
    warehouse: OnceLock<String>,
    /// Whether no lane has found a table to write to when one last looked.
    unfit: AtomicBool,
    /// The number of times that a lane has looked.
    turns: AtomicU64,
    /// For the one that looks before it makes a file.
    looks: tokio::sync::Mutex<()>,
    known: Mutex<write::Known>,
    /// The number of the first row of the next file.
    rows: AtomicU64,
    retries: AtomicU64,
    /// Failed commits that can have or get an effect.
    doubts: AtomicU64,
    stopped: AtomicBool,
    /// Of all compactions that are over.
    seen: Mutex<Option<Evidence>>,
    notes: Mutex<Vec<Note>>,
    error: OnceLock<Error>,
}

/// What an operation did.
#[derive(Clone, Copy, Debug)]
pub struct Done {
    /// Of the rows, without those of the metadata.
    pub bytes: u64,
    /// Of its last request.
    pub latency_us: u64,
    pub ttfb_us: u64,
}

impl Tables {
    /// For a step with the settings of the engine.
    pub fn new(config: &Value) -> Result<Self, String> {
        let settings = Settings::parse(config)?;
        let (control, files) = settings::clients(config)?;
        Ok(Self {
            settings,
            control,
            files,
            arn: OnceCell::new(),
            warehouse: OnceLock::new(),
            unfit: AtomicBool::new(true),
            turns: AtomicU64::new(0),
            looks: tokio::sync::Mutex::default(),
            known: Mutex::default(),
            rows: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            doubts: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            seen: Mutex::default(),
            notes: Mutex::default(),
            error: OnceLock::new(),
        })
    }

    /// Say now what would fail every request.
    pub fn ready(&self) -> Result<(), String> {
        self.control.ready()?;
        self.files.ready()
    }

    pub fn mode(&self) -> Mode {
        self.settings.mode
    }

    /// Wait for nothing any more, as the step has to end before its work does.
    pub fn stop(&self) {
        self.stopped.store(true, Relaxed);
    }

    pub fn lane(self: &Arc<Self>) -> Lane {
        Lane {
            control: self.control.client(),
            files: self.files.client(),
            shared: self.clone(),
            took: (0, 0),
            last: None,
            made: None,
        }
    }

    /// What the log of the step says before the first request.
    pub fn introduction(&self) -> Vec<Note> {
        let mut all = self.files.introduction();
        all.dedup();
        all
    }

    /// Likewise after the last one.
    pub fn summary(&self) -> Vec<Note> {
        let notes = self.notes.lock();
        let mut all = std::mem::take(&mut *notes.unwrap_or_else(PoisonError::into_inner));
        let doubts = self.doubts.load(Relaxed);
        if doubts > 0 {
            all.push(("WARN", format!("{doubts} operations failed because nobody knows whether their commits had an effect, so the table can have their files")));
        }
        all.extend(self.control.summary());
        all.extend(self.files.summary());
        all
    }

    /// One line for each distinct TLS negotiation.
    pub fn tls_evidence(&self) -> Vec<String> {
        let mut all = self.control.tls_evidence();
        all.extend(self.files.tls_evidence());
        all.sort_unstable();
        all.dedup();
        all
    }

    /// Why the first failed operation has failed.
    pub fn error(&self) -> Option<&Error> {
        self.error.get()
    }

    pub fn evidence(&self) -> Evidence {
        let seen = *self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        Evidence {
            retries: self.retries.load(Relaxed),
            ..seen.unwrap_or_default()
        }
    }

    fn note(&self, level: &'static str, text: String) {
        let notes = self.notes.lock();
        let mut notes = notes.unwrap_or_else(PoisonError::into_inner);
        if notes.len() < NOTES {
            notes.push((level, text));
        } else if notes.len() == NOTES {
            notes.push(("WARN", "the step has more messages like these".into()));
        }
    }
}

/// Does one operation at a time.
pub struct Lane {
    shared: Arc<Tables>,
    control: Client,
    files: Client,
    /// The latency and the time to the first byte of the last request.
    took: (u64, u64),
    /// When it began to append the last file.
    last: Option<Instant>,
    made: Option<Result<write::Made, Error>>,
}

impl Lane {
    /// Do what does not belong to the time of the next operation: make its
    /// data, and wait as long as a writer pauses.
    pub async fn prepare(&mut self) {
        if self.shared.settings.mode != Mode::Write {
            return;
        }
        if self.made.is_none() {
            let made = self.make_file().await;
            self.made = Some(made);
        }
        if let Some(last) = self.last {
            let next = last + self.shared.settings.pause;
            tokio::time::sleep_until(next.into()).await;
        }
    }

    /// Do the operation with this number.
    pub async fn perform(&mut self, index: u64) -> Result<Done, Error> {
        self.took = (0, 0);
        let done = match self.shared.settings.mode {
            Mode::Provision => self.provision().await.map(|()| 0),
            Mode::Compact => self.compact().await.map(|()| 0),
            Mode::Catalog => self.look().await.map(|()| 0),
            Mode::Seed => {
                let first = self.shared.settings.first;
                self.seed(first + index).await.map(|()| 0)
            }
            Mode::Write => {
                self.last = Some(Instant::now());
                let made = match self.made.take() {
                    Some(made) => made,
                    None => self.make_file().await,
                };
                match made {
                    Ok(made) => self.append(made).await,
                    Err(reason) => Err(reason),
                }
            }
        };
        let (latency_us, ttfb_us) = self.took;
        let done = done.map(|bytes| Done {
            bytes,
            latency_us,
            ttfb_us,
        });
        done.inspect_err(|reason| {
            self.shared.error.get_or_init(|| reason.clone());
        })
    }
}
