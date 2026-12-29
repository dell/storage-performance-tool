use serde::{Deserialize, Serialize};
use spt_data::{MANIFEST_HEADER, MAX_ITEM_ROW, SizeBounds, size_exponent as exponent};
use std::{
    fs::File,
    io::{BufRead, BufReader, Read, Seek},
    time::Instant,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Reason {
    MalformedItem,
    ReadFailed,
    BudgetExpired,
    NotAFile,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Summary {
    #[serde(default)]
    pub source: String,
    pub complete: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<Reason>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    pub items: u64,
    pub bounds: Vec<[u64; 2]>,
    #[serde(default)]
    pub millis: u64,
}

impl Summary {
    pub(super) fn why(&self) -> String {
        let reason = match self.reason {
            Some(Reason::MalformedItem) => "a malformed item",
            Some(Reason::ReadFailed) => "a read failure",
            Some(Reason::BudgetExpired) => "its read budget expired",
            Some(Reason::NotAFile) => "the items do not come from a file",
            None => "incomplete summary",
        };
        let mut text = format!("{}: {reason}", self.source);
        if !self.detail.is_empty() {
            text.push_str(&format!(" ({})", self.detail));
        }
        text
    }

    pub(super) fn checked_bounds(&self) -> Result<&[[u64; 2]], &'static str> {
        let mut previous = None;
        let mut needed = 0;
        for &[low, high] in &self.bounds {
            let e = exponent(high);
            if low > high
                || high > i64::MAX as u64
                || exponent(low) != e
                || previous.is_some_and(|p| p >= e)
            {
                return Err("invalid NIC pool item bounds");
            }
            previous = Some(e);
            needed += if low == high { 1 } else { 2 };
        }
        if self.reason.is_some()
            || self.items < needed
            || (self.items == 0) != self.bounds.is_empty()
        {
            return Err("inconsistent NIC pool item summary");
        }
        Ok(&self.bounds)
    }

    /// Retain only extrema per power-of-two range. The caller owns the
    /// deadline and cancellation flag. Never copy input records into errors.
    pub fn scan(file: File, source: String, mut stopped: impl FnMut() -> bool) -> Self {
        let start = Instant::now();
        let mut summary = Self {
            source,
            complete: false,
            reason: None,
            detail: String::new(),
            items: 0,
            bounds: vec![],
            millis: 0,
        };
        let mut sizes = SizeBounds::default();
        let result = Self::read(file, &mut stopped, &mut sizes);
        summary.items = sizes.items;
        summary.reason = result
            .err()
            .or_else(|| stopped().then_some(Reason::BudgetExpired));
        summary.complete = summary.reason.is_none();
        if summary.complete {
            summary.bounds = sizes.ranges;
        }
        summary.millis = start.elapsed().as_millis() as u64;
        summary
    }

    /// Sizes taken from an inventory that has been read completely.
    pub fn listed(source: &str, sizes: SizeBounds) -> Self {
        Self {
            source: source.into(),
            complete: true,
            reason: None,
            detail: String::new(),
            items: sizes.items,
            bounds: sizes.ranges,
            millis: 0,
        }
    }

    fn read(
        mut file: File,
        stopped: &mut impl FnMut() -> bool,
        sizes: &mut SizeBounds,
    ) -> Result<(), Reason> {
        use Reason::*;
        let meta = file.metadata().map_err(|_| ReadFailed)?;
        if !meta.is_file() {
            return Err(NotAFile);
        }
        file.rewind().map_err(|_| ReadFailed)?;
        let mut input = BufReader::new(file);
        let mut line = Vec::new();
        let mut consumed = 0;
        let mut manifest = false;
        let mut quoted = false;
        loop {
            if stopped() {
                return Err(BudgetExpired);
            }
            let offset = line.len();
            let n = input
                .by_ref()
                .take((MAX_ITEM_ROW + 1 - offset) as u64)
                .read_until(b'\n', &mut line)
                .map_err(|_| ReadFailed)?;
            if n == 0 {
                if quoted {
                    return Err(MalformedItem);
                }
                break;
            }
            if line.len() > MAX_ITEM_ROW {
                return Err(MalformedItem);
            }
            consumed += n as u64;
            if consumed == n as u64 && line == MANIFEST_HEADER {
                manifest = true;
            } else if manifest {
                // Quoted newlines belong to the key. Paired escaped quotes
                // leave the parity unchanged. Validate syntax at record end.
                for &byte in &line[offset..] {
                    if byte == b'"' {
                        quoted = !quoted;
                    }
                }
                if quoted {
                    continue;
                }
                sizes.record(spt_data::manifest_size(&line).ok_or(MalformedItem)?);
            } else {
                sizes.record(spt_data::item_size(&line).ok_or(MalformedItem)?);
            }
            line.clear();
        }
        if meta.len() != consumed
            || input.get_ref().metadata().map_err(|_| ReadFailed)?.len() != consumed
        {
            return Err(ReadFailed);
        }
        Ok(())
    }
}
