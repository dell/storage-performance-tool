//! New objects whose names begin with expressions. As in v5, each object has its
//! own values.
use crate::{UNLISTED, names::Latest, naming::Naming};
use spt_core::buckets::{can_change, divide};

/// A text that can be another one each time that somebody asks for it.
pub type Text = Box<dyn Fn() -> Result<String, String> + Send + Sync>;

/// Why an object does not get what its expressions gave.
pub const UNLISTABLE: &str = "item.output.path and item.naming.prefix gave a name with a comma or a line break, which no item list can have";

/// What gives the texts before the names.
pub(crate) struct Evaluated {
    path: Option<Text>,
    prefix: Option<Text>,
    /// An item list has to have them.
    listed: bool,
    /// What comes before the name of each object, and that, which begins at this
    /// index. Only if somebody asks for an object again, which can be by another
    /// driver.
    known: Option<Latest<(String, usize)>>,
}

/// Whether objects with this path and prefix need one.
pub(crate) fn is_needed(path: &str, prefix: &str) -> bool {
    can_change(path) || can_change(prefix)
}

/// Refuse a path and a prefix that do not say which bucket the objects get.
pub(crate) fn check(path: &str, prefix: &str) -> Result<(), String> {
    let (setting, text) = match path {
        "" | "/" => ("item.naming.prefix", prefix),
        _ => ("item.output.path", path),
    };
    if can_change(divide(text.trim_start_matches('/')).0) {
        return Err(format!(
            "the bucket in {setting} cannot be an expression that changes, only what follows it can"
        ));
    }
    Ok(())
}

impl Evaluated {
    /// `read` refuses a text that has no value.
    pub fn new(
        path: &str,
        prefix: &str,
        read: impl Fn(&str) -> Result<Text, String>,
    ) -> Result<Self, String> {
        let read = |setting, text: &str| {
            let text = can_change(text).then(|| read(text)).transpose();
            text.map_err(|reason| format!("{reason} in {setting}"))
        };
        Ok(Self {
            path: read("item.output.path", path)?,
            prefix: read("item.naming.prefix", prefix)?,
            listed: false,
            known: None,
        })
    }

    /// An item list will have them.
    pub fn list(&mut self) {
        self.listed = true;
    }

    /// Others need the same names later.
    pub fn keep(&mut self) {
        self.known = Some(Latest::new());
    }

    pub fn forget(&self, row: u64) {
        if let Some(known) = &self.known {
            known.forget(row);
        }
    }

    /// Append the path of the object at `row`, which `join` makes of what comes
    /// before its name, and of that.
    pub fn path(
        &self,
        names: &Naming,
        row: u64,
        path: &str,
        join: impl Fn(&mut String, &str, &str),
        buf: &mut String,
    ) -> Result<(), String> {
        let add = |buf: &mut String, text: &Option<Text>, setting, constant| {
            match text {
                None => buf.push_str(constant),
                Some(text) => {
                    buf.push_str(&text().map_err(|reason| format!("{reason} in {setting}"))?);
                }
            }
            Ok::<_, String>(())
        };
        let make = || {
            let mut text = String::new();
            add(&mut text, &self.path, "item.output.path", path)?;
            let start = text.len();
            add(
                &mut text,
                &self.prefix,
                "item.naming.prefix",
                names.prefix(),
            )?;
            names.end(row, &mut text);
            Ok::<_, String>((text, start))
        };
        let mut give = |(text, start): &(String, usize)| {
            let (path, name) = text.split_at(*start);
            join(buf, path, name);
        };
        match &self.known {
            None => give(&make()?),
            Some(known) => known.get(row, make, give)?,
        }
        if self.listed && buf.contains(UNLISTED) {
            return Err(UNLISTABLE.into());
        }
        Ok(())
    }
}
