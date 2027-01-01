//! Waiting for the service to merge the files of a table.
use crate::{Error, Evidence, Lane, write::now_ms};
use std::{
    sync::PoisonError,
    time::{Duration, Instant},
};

impl Lane {
    /// The number of data files of the table, and how large they are, if it
    /// says that.
    async fn count(&mut self) -> Result<(u64, u64), Error> {
        let place = self.place().await?;
        let mut table = self.read(&place).await?;
        let (number, size) = table.totals().map_err(Error::new)?;
        let number = match number {
            Some(number) => number,
            None => {
                self.read_list(&mut table).await?;
                table.listed()
            }
        };
        Ok((number, size.unwrap_or_default()))
    }

    /// Ask for a compaction, and wait until the table has few enough files.
    pub async fn compact(&mut self) -> Result<(), Error> {
        let shared = self.shared.clone();
        let settings = &shared.settings;
        let (before, size) = self.count().await?;
        let goal = settings.goal(size);
        let (began, start_ms) = (Instant::now(), now_ms());
        let record = |complete_ms: i64, duration_ms: u64, after: u64| {
            let seen = shared.seen.lock();
            *seen.unwrap_or_else(PoisonError::into_inner) = Evidence {
                retries: 0,
                start_ms: start_ms as u64,
                complete_ms: complete_ms as u64,
                duration_ms,
                before,
                after,
            };
        };
        self.maintain().await?;
        record(0, 0, before);
        let polls = settings.polls;
        shared.note("INFO", format!("compaction triggered, polling for convergence (targetFileCount={goal}, stabilizationPolls={polls}), the table has {before} files"));
        if before <= goal {
            shared.note("WARN", format!("the table has {before} files, no more than the {goal} that a compaction may leave, so this measures no compaction"));
        }
        let (mut stable, mut last) = (0, before);
        loop {
            let elapsed = began.elapsed();
            if elapsed >= settings.patience {
                let text = format!(
                    "compaction poll timed out after {}ms, last fileCount={last}",
                    elapsed.as_millis()
                );
                shared.note("WARN", text.clone());
                return Err(Error::new(text));
            }
            // At least a little, as a service has to do the work.
            let wait = settings.poll.max(Duration::from_millis(1));
            tokio::time::sleep(wait.min(settings.patience - elapsed)).await;
            last = match self.count().await {
                Ok((number, _)) => number,
                Err(reason) => {
                    let text = format!("compaction poll error fetching file count: {reason}");
                    shared.note("WARN", text);
                    continue;
                }
            };
            record(0, 0, last);
            stable = if last <= goal { stable + 1 } else { 0 };
            let took = began.elapsed();
            if stable >= polls && took <= settings.patience {
                let took = took.as_millis() as u64;
                record(start_ms + took as i64, took, last);
                shared.note(
                    "INFO",
                    format!("compaction converged in {took}ms, fileCount={last} (was {before})"),
                );
                return Ok(());
            }
        }
    }
}
