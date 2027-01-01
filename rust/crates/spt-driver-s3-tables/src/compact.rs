//! Waiting for the service to merge the files of a table.
use crate::{Error, Evidence, Lane, Tables, write::now_ms};
use std::{
    sync::{Arc, PoisonError, atomic::Ordering::Relaxed},
    time::{Duration, Instant},
};

/// How soon a wait notices that the step stops.
const LOOK: Duration = Duration::from_millis(100);

/// What a compaction knows, which the step gets however that ends.
struct Watch {
    shared: Arc<Tables>,
    seen: Evidence,
}

impl Drop for Watch {
    fn drop(&mut self) {
        let all = self.shared.seen.lock();
        let mut all = all.unwrap_or_else(PoisonError::into_inner);
        *all = Some(all.map_or(self.seen, |all| all.join(self.seen)));
    }
}

impl Lane {
    /// The number of data files of the table, and how large they are, if it
    /// says that.
    async fn count(&mut self) -> Result<(u64, Option<u64>), Error> {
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
        Ok((number, size))
    }

    /// Ask for a compaction, and wait until the table has few enough files.
    pub async fn compact(&mut self) -> Result<(), Error> {
        let shared = self.shared.clone();
        let settings = &shared.settings;
        let mut watch = Watch {
            shared: shared.clone(),
            seen: Evidence::default(),
        };
        let (before, size) = self.count().await?;
        if size.is_none() && settings.total == 0 {
            return Err(Error::new(
                "the table does not say how large its files are, so this needs storage.s3tables.totalIngestBytes",
            ));
        }
        let goal = settings.goal(size.unwrap_or_default());
        let (began, start_ms) = (Instant::now(), now_ms() as u64);
        let deadline = began + settings.patience;
        self.maintain().await?;
        watch.seen = Evidence {
            start_ms,
            before,
            after: before,
            ..watch.seen
        };
        let polls = settings.polls;
        shared.note("INFO", format!("compaction triggered, polling for convergence (targetFileCount={goal}, stabilizationPolls={polls}), the table has {before} files"));
        if before <= goal {
            shared.note("WARN", format!("the table has {before} files, no more than the {goal} that a compaction may leave, so this measures no compaction"));
        }
        let (mut stable, mut last, mut failed) = (0, before, 0);
        loop {
            let elapsed = began.elapsed();
            if elapsed >= settings.patience {
                let text = format!(
                    "compaction poll timed out after {}ms, last fileCount={last}, failed polls={failed}",
                    elapsed.as_millis()
                );
                shared.note("WARN", text.clone());
                return Err(Error::new(text));
            }
            // At least a little, as a service has to do the work.
            let wait = settings.poll.max(Duration::from_millis(1));
            let until = (Instant::now() + wait).min(deadline);
            loop {
                if shared.stopped.load(Relaxed) {
                    return Err(Error::new(
                        "the step stopped before the compaction was over",
                    ));
                }
                let rest = until.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    break;
                }
                tokio::time::sleep(rest.min(LOOK)).await;
            }
            if Instant::now() >= deadline {
                continue;
            }
            // Nor does an answer count that comes after it.
            last = match tokio::time::timeout_at(deadline.into(), self.count()).await {
                Err(_) => continue,
                Ok(Ok((number, _))) => number,
                Ok(Err(reason)) => {
                    failed += 1;
                    // There can be very many of them.
                    if failed == 1 {
                        let text = format!("compaction poll error fetching file count: {reason}");
                        shared.note("WARN", text);
                    }
                    continue;
                }
            };
            watch.seen.after = last;
            stable = if last <= goal { stable + 1 } else { 0 };
            let took = began.elapsed();
            if stable >= polls {
                let took = took.as_millis() as u64;
                // 0 is no end.
                watch.seen.complete_ms = start_ms + took;
                watch.seen.duration_ms = took;
                shared.note(
                    "INFO",
                    format!("compaction converged in {took}ms, fileCount={last} (was {before})"),
                );
                return Ok(());
            }
        }
    }
}
