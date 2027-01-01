//! What a step does, and with which table.
use serde_json::{Value, json};
use spt_driver_s3::ClientConfig;
use std::{ops::RangeInclusive, time::Duration};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    /// Make the table bucket, the namespace and the table.
    Provision,
    /// Append a file to the table.
    Write,
    /// Ask for a compaction and wait for it.
    Compact,
    /// Make one of the tables that the catalog is measured with.
    Seed,
    /// Ask for one of them, or for the list of a namespace.
    Catalog,
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub mode: Mode,
    pub bucket: String,
    pub namespace: String,
    pub table: String,
    /// The size of a file that a writer appends, or of those that the service
    /// is to make of smaller ones.
    pub target: u64,
    /// How much all writers of a run append, for the number of files that a
    /// compaction leaves.
    pub total: u64,
    /// From one start of a writer to the next.
    pub pause: Duration,
    pub poll: Duration,
    pub patience: Duration,
    pub tolerance: f64,
    /// How often in a row the table must have few enough files.
    pub polls: u64,
    pub namespaces: u64,
    /// In each of them.
    pub tables: u64,
    /// The number of the first table that a step makes for the catalog.
    pub first: u64,
}

const NAME: &str = "storage.s3tables";

impl Settings {
    /// From the settings of the engine.
    pub fn parse(config: &Value) -> Result<Self, String> {
        let own = &config["storage"]["s3tables"];
        let text = |name: &str| {
            let value = own[name].as_str().unwrap_or_default();
            if value.is_empty() {
                return Err(format!("the s3-tables storage driver needs {NAME}.{name}"));
            }
            Ok(value.to_owned())
        };
        let int = |name: &str, valid: RangeInclusive<i64>| {
            let value = own[name].as_i64().filter(|n| valid.contains(n));
            let value = value.map(|n| n as u64);
            value.ok_or_else(|| {
                let (least, most) = (valid.start(), valid.end());
                format!("{NAME}.{name} must be a whole number from {least} to {most}")
            })
        };
        const MOST: i64 = i32::MAX as i64;
        let millis = |name: &str| int(name, 0..=MOST).map(Duration::from_millis);
        let mode = match &*text("opMode")? {
            "provision" => Mode::Provision,
            "tableWrite" => Mode::Write,
            "tableCompactionPoll" => Mode::Compact,
            "catalogSeed" => Mode::Seed,
            "tableCatalog" => Mode::Catalog,
            other => return Err(format!("Unsupported opMode: {other}")),
        };
        let tolerance = own["compactionToleranceFactor"].as_f64();
        let naming = &config["item"]["naming"];
        let serial = naming["type"].as_str();
        let serial = serial.is_some_and(|kind| kind.eq_ignore_ascii_case("serial"));
        let first = match &naming["seed"] {
            Value::Number(seed) if serial && mode == Mode::Seed => {
                (seed.as_u64()).ok_or("catalogSeed needs item.naming.seed of 0 or more")?
            }
            _ => 0,
        };
        let settings = Self {
            mode,
            bucket: text("bucket")?,
            namespace: text("namespace")?,
            table: text("tableName")?,
            target: int("targetFileSizeBytes", 1..=MOST)?,
            total: int("totalIngestBytes", 0..=MOST)?,
            pause: millis("commitFreqMs")?,
            poll: millis("compactionPollIntervalMs")?,
            patience: int(
                "compactionPollTimeoutMs",
                i64::from(mode == Mode::Compact)..=MOST,
            )
            .map(Duration::from_millis)?,
            tolerance: tolerance
                .filter(|factor| factor.is_finite() && *factor > 0.)
                .ok_or_else(|| format!("{NAME}.compactionToleranceFactor must be positive"))?,
            polls: int("compactionStabilizationPolls", 1..=MOST)?,
            namespaces: int("namespaceCount", 1..=MOST)?,
            tables: int("tablesPerNamespace", 1..=MOST)?,
            first,
        };
        Ok(settings)
    }

    /// How many files a table of `size` bytes may have after a compaction.
    pub fn goal(&self, size: u64) -> u64 {
        let files = size.max(self.total) as f64 / self.target as f64;
        (files * self.tolerance).ceil() as u64
    }
}

/// The clients for the requests about tables, and for their files.
pub fn clients(config: &Value) -> Result<(ClientConfig, ClientConfig), String> {
    if config["storage"]["auth"]["version"] != 4 {
        return Err("the s3-tables storage driver needs storage.auth.version=4".into());
    }
    let (mut about, mut files) = (config.clone(), config.clone());
    let given = config["storage"]["s3tables"]["controlPlaneEndpoint"].as_str();
    let given = given.unwrap_or_default().trim();
    let net = |config: &mut Value, group: &str, name: &str, value: Value| {
        config["storage"]["net"][group][name] = value;
    };
    if given.is_empty() {
        if let Some(addrs) = config["storage"]["net"]["node"]["addrs"].as_array() {
            // AWS has one endpoint for the tables and one for the files, and
            // either of them names the other.
            let change = |from: &str, to: &str| {
                let all = addrs.iter().map(|addr| {
                    let addr = addr.as_str().unwrap_or_default();
                    let other = addr.strip_prefix(from);
                    let other = other.filter(|rest| rest.contains(".amazonaws.com"));
                    other.map_or_else(|| addr.to_owned(), |rest| format!("{to}{rest}"))
                });
                json!(all.collect::<Vec<_>>())
            };
            net(&mut about, "node", "addrs", change("s3.", "s3tables."));
            net(&mut files, "node", "addrs", change("s3tables.", "s3."));
        }
    } else {
        let (secure, rest) = match given.split_once("://") {
            None => (None, given),
            Some(("http", rest)) => (Some(false), rest),
            Some(("https", rest)) => (Some(true), rest),
            Some(_) => return Err(format!("{NAME}.controlPlaneEndpoint is no HTTP endpoint")),
        };
        let host = rest.strip_suffix('/').unwrap_or(rest);
        if host.is_empty() || host.contains(['/', '@', '?', '#']) {
            return Err(format!(
                "{NAME}.controlPlaneEndpoint is no host with a port"
            ));
        }
        net(&mut about, "node", "addrs", json!([host]));
        if let Some(secure) = secure {
            net(&mut about, "ssl", "enabled", secure.into());
            net(
                &mut about,
                "node",
                "port",
                if secure { 443 } else { 80 }.into(),
            );
        }
    }
    let about = ClientConfig::from_config(&about)
        .map_err(|err| format!("for requests about tables: {err}"))?;
    Ok((about, ClientConfig::from_config(&files)?))
}
