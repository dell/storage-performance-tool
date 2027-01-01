//! Which buckets a run uses. It can spread its new objects over several.
use crate::{Environment, Flags, Workload};
use serde_json::{Value, json};
use spt_core::buckets::{MOST, generated, listed_problem};
use std::{collections::HashMap, fs, io::BufRead, path::Path};

#[derive(clap::Args)]
pub(super) struct BucketFlags {
    /// Target bucket (S3_BUCKET).
    #[arg(short = 'b', long)]
    pub bucket: Option<String>,
    /// Spread new objects over the buckets BUCKET-0 to BUCKET-(N-1), where N
    /// is 1 to 1000. For write, write-verify, mixed, and a read or delete that
    /// seeds its objects.
    #[arg(long, value_name = "N", allow_negative_numbers = true)]
    pub bucket_count: Option<i64>,
    /// Spread new objects over these buckets, comma-separated or repeated
    /// (S3_BUCKETS). Missing ones are created unless
    /// --provision-target-bucket=false. Use this, --buckets-file, or --bucket
    /// with or without --bucket-count.
    #[arg(long, value_name = "LIST", value_delimiter = ',')]
    pub buckets: Vec<String>,
    /// Read the names for --buckets from a regular file, one per line, without
    /// blank lines and those that begin with #.
    #[arg(long, value_name = "FILE")]
    pub buckets_file: Option<String>,
    /// Measure each of several buckets, and write metrics.bucket.total.csv and
    /// metrics.bucket.steady.total.csv.
    #[arg(long, action = clap::ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true", default_value = "true")]
    pub bucket_metrics: bool,
}

/// More than one bucket for new objects.
#[derive(Clone)]
pub(super) struct Several {
    /// `storage.targetBucket`, without the permission to create one.
    pub setting: Value,
    /// The names follow from the path of the objects, which each step needs.
    pub counted: bool,
    source: String,
    /// The list is that of the environment.
    profile: bool,
    first: String,
    last: String,
    count: usize,
}

impl Several {
    fn of(source: String, setting: Value, counted: bool, names: &[String]) -> Self {
        Self {
            setting,
            counted,
            source,
            profile: false,
            first: names.first().cloned().unwrap_or_default(),
            last: names.last().cloned().unwrap_or_default(),
            count: names.len(),
        }
    }

    /// Those of a list.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        let names = self.setting["names"].as_array().into_iter().flatten();
        names.filter_map(Value::as_str)
    }

    pub fn count(&self) -> usize {
        self.count
    }

    pub fn note(&self) -> String {
        let Self {
            first, last, count, ..
        } = self;
        format!("Buckets: {count} ({first} ... {last})")
    }
}

#[derive(Default)]
pub(super) struct Chosen {
    /// The only one, or that in the path of new objects, whose place another
    /// one of several takes.
    pub bucket: Option<String>,
    pub several: Option<Several>,
}

const LIST: &str = "S3_BUCKETS";
pub(super) const INVALID: &str = "missing or invalid --bucket or S3_BUCKET";

impl Flags {
    pub(super) fn choose_buckets(
        &self,
        env: &Environment,
        workload: Workload,
        warnings: &mut Vec<String>,
    ) -> Result<Chosen, String> {
        let flags = &self.bucket_set;
        let count = flags.bucket_count.unwrap_or(1);
        let count = usize::try_from(count)
            .ok()
            .filter(|count| (1..=MOST).contains(count))
            .ok_or_else(|| format!("--bucket-count must be between 1 and {MOST}, got {count}"))?;
        let single = flags.bucket.is_some() || flags.bucket_count.is_some();
        let source = match (&flags.buckets[..], &flags.buckets_file) {
            ([_, ..], Some(_)) => {
                return Err(
                    "--buckets and --buckets-file cannot be used together; list the buckets once"
                        .into(),
                );
            }
            ([_, ..], None) => "--buckets",
            (_, Some(_)) => "--buckets-file",
            _ if env.get(LIST).is_some() && !single => LIST,
            _ => return self.one_base(env, workload, count),
        };
        if flags.bucket_count.is_some() {
            return Err(format!(
                "{source} and --bucket-count cannot be used together: a list names every bucket of the set (use --bucket with --bucket-count for generated names)"
            ));
        }
        if flags.bucket.is_some() {
            return Err(format!(
                "{source} and --bucket cannot be used together: a list names every bucket of the set"
            ));
        }
        let names = match &flags.buckets_file {
            Some(file) => in_file(file)?,
            None if source == LIST => trimmed(env.get(LIST).unwrap_or_default().split(',')),
            None => trimmed(flags.buckets.iter().map(String::as_str)),
        };
        check(&names).map_err(|problem| format!("{source}: {problem}"))?;
        let profile = source == LIST;
        if profile && env.get("S3_BUCKET").is_some() {
            warnings.push(format!(
                "using {LIST} for the target buckets, S3_BUCKET is ignored"
            ));
        }
        let bucket = names.first().cloned();
        if names.len() < 2 {
            return Ok(Chosen {
                bucket,
                several: None,
            });
        }
        let source = format!("{source} with {} buckets", names.len());
        let several = Several {
            profile,
            ..Several::of(source, json!({"names": names}), false, &names)
        };
        self.allow(workload, several, bucket)
    }

    /// A run without buckets for objects cannot have several. It does not care
    /// about one, or about those of the environment.
    pub(super) fn check_no_bucket_set(&self, workload: Workload) -> Result<(), String> {
        let flags = &self.bucket_set;
        let several = flags.bucket_count.is_some()
            || !flags.buckets.is_empty()
            || flags.buckets_file.is_some();
        if several {
            self.choose_buckets(&Environment::default(), workload, &mut Vec::new())?;
        }
        Ok(())
    }

    /// `count` buckets with the name of `--bucket`.
    pub(super) fn one_base(
        &self,
        env: &Environment,
        workload: Workload,
        count: usize,
    ) -> Result<Chosen, String> {
        let given = self.bucket_set.bucket.as_deref();
        let given = given.or(env.get("S3_BUCKET")).unwrap_or_default().trim();
        // A delete may take the lack of a bucket as leave to use all of them,
        // so a slash alone is an error.
        let bucket = given.trim_start_matches('/');
        if !given.is_empty() && listed_problem(bucket).is_some() {
            return Err(INVALID.into());
        }
        let bucket = Some(bucket).filter(|name| !name.is_empty());
        if count == 1 {
            return Ok(Chosen {
                bucket: bucket.map(Into::into),
                several: None,
            });
        }
        let source = format!("--bucket-count {count}");
        let several = Several::of(source, json!({"count": count}), true, &[]);
        let allowed = self.allow(workload, several, None)?;
        let bucket = bucket.ok_or(INVALID)?;
        let names = generated(bucket, count).map_err(|e| format!("--bucket-count: {e}"))?;
        let several = allowed.several.map(|several| {
            let Several {
                setting, source, ..
            } = several;
            Several::of(source, setting, true, &names)
        });
        Ok(Chosen {
            bucket: Some(bucket.into()),
            several,
        })
    }

    /// Whether the workload can spread its new objects.
    fn allow(
        &self,
        workload: Workload,
        several: Several,
        bucket: Option<String>,
    ) -> Result<Chosen, String> {
        let source = &several.source;
        let listed = self.items_file.is_some();
        let reason = match workload {
            Workload::Read if listed => {
                Some("read --items-file: the items file records each object's bucket")
            }
            Workload::Delete if listed => {
                Some("delete --items-file: the items file records each object's bucket")
            }
            Workload::Delete if self.delete.delete_existing == Some(true) => {
                Some("delete --delete-existing, which discovers objects in a single bucket")
            }
            Workload::ReadVerify => Some("read-verify, which lists a single bucket"),
            Workload::List => Some("list, which lists a single bucket"),
            Workload::Mock => Some("mock workload"),
            Workload::Tables => Some("tables workload"),
            _ => None,
        };
        if let Some(reason) = reason {
            let way_out = match workload {
                _ if !several.profile => "",
                Workload::Delete if listed => {
                    "; the manifest names its own buckets, so clear both variables for this run (S3_BUCKET= S3_BUCKETS= spt run ...)"
                }
                _ => "; choose one bucket with --bucket",
            };
            return Err(format!("{source} is not supported for {reason}{way_out}"));
        }
        if workload == Workload::Delete && self.delete.delete_batch_size.unwrap_or(100) > 1 {
            let with = if several.counted { "with" } else { "and" };
            return Err(format!(
                "{source} {with} seeded delete requires --delete-batch-size=1: each DELETE request covers one bucket, and batching across buckets is not supported"
            ));
        }
        Ok(Chosen {
            bucket,
            several: Some(several),
        })
    }
}

fn trimmed<'a>(names: impl Iterator<Item = &'a str>) -> Vec<String> {
    names.map(|name| name.trim().to_owned()).collect()
}

fn in_file(path: &str) -> Result<Vec<String>, String> {
    let path = path.trim();
    if path.is_empty() {
        return Err("--buckets-file needs a file path".into());
    }
    let unread = |e: std::io::Error| format!("--buckets-file {path} cannot be read: {e}");
    let file = Path::new(path);
    if !fs::metadata(file).map_err(unread)?.is_file() {
        return Err(format!("--buckets-file {path} is not a regular file"));
    }
    let mut names = Vec::new();
    for line in std::io::BufReader::new(fs::File::open(file).map_err(unread)?).lines() {
        let line = line.map_err(unread)?;
        // Some editors begin a file with a byte order mark.
        let name = line.trim_start_matches('\u{feff}').trim();
        if name.is_empty() || name.starts_with('#') {
            continue;
        }
        if names.len() == MOST {
            return Err(format!(
                "--buckets-file {path} lists more than {MOST} bucket names"
            ));
        }
        names.push(name.to_owned());
    }
    if names.is_empty() {
        return Err(format!("--buckets-file {path} lists no bucket names"));
    }
    Ok(names)
}

fn check(names: &[String]) -> Result<(), String> {
    if names.len() > MOST {
        return Err(format!(
            "{} bucket names are listed, at most {MOST}",
            names.len()
        ));
    }
    let mut seen = HashMap::new();
    for (name, n) in names.iter().zip(1..) {
        if let Some(problem) = listed_problem(name) {
            return Err(format!("bucket name {n} \"{name}\" {problem}"));
        }
        if let Some(first) = seen.insert(name, n) {
            return Err(format!(
                "bucket name {n} \"{name}\" repeats bucket name {first}"
            ));
        }
    }
    Ok(())
}
