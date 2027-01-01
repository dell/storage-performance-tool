//! The existing objects that a load works on, and who gets which.
use super::*;
use spt_cluster::inventory::Inventory;

pub(super) struct Objects {
    /// The input of the load, and what a mixed step deletes.
    files: [Option<PathBuf>; 2],
    /// The same lists, to find out where their objects are.
    lists: [Option<ItemPlan>; 2],
    /// The storage has buckets.
    buckets: bool,
    /// Every engine needs an object of the first list.
    each_reads: bool,
    op: OpType,
    mock_root: Option<String>,
    /// An item list will have the names of the objects.
    pub listed: bool,
}

/// What each participant gets of the two lists.
pub(super) type Shares = [Option<Vec<Inventory>>; 2];

type Check<'a> = &'a dyn Fn() -> Result<(), String>;

impl Objects {
    /// Of `load`, as the first participant got it. Every one has the same
    /// files.
    pub fn of(load: ValidatedLoad, v: &Value) -> Self {
        let buckets = load.target.is_some();
        let (op, mock_root) = (load.op, load.mock_root);
        let listed = load.output.is_some() && load.integrity.is_none();
        match load.mixed {
            Some(mixed) => Self {
                each_reads: mixed.reads(),
                files: mixed.files(),
                lists: mixed.lists(load.items),
                buckets,
                op,
                mock_root,
                listed: false,
            },
            None => {
                let file = v["item"]["input"]["file"].as_str();
                let file = file.filter(|path| !path.is_empty() && !load.place.handed());
                Self {
                    files: [file.map(PathBuf::from), None],
                    lists: [Some(load.items), None],
                    buckets,
                    each_reads: false,
                    op,
                    mock_root,
                    listed,
                }
            }
        }
    }

    pub fn has_input(&self) -> bool {
        self.files[0].is_some()
    }

    /// Open the input of the load, which is the only one that uses it.
    pub fn open(&mut self, stop: &dyn Fn() -> bool) -> Result<Items, String> {
        let list = self.lists[0].take().ok_or("a load without a list")?;
        list.open_until(stop).map_err(|e| e.to_string())
    }

    /// Split the input of a load that is not mixed.
    pub fn scatter(
        &self,
        plan: &LinearPlan<'_>,
        integrity: Option<&mut integrity::Settings>,
        cancel: &AtomicBool,
        check: Check<'_>,
    ) -> Result<Shares, String> {
        let Some(source) = &self.files[0] else {
            return Ok([None, None]);
        };
        let mut path = String::new();
        let mut bucket = None;
        let mut one_bucket = |path: &str| {
            let name = driver::bucket_name(path)?;
            if bucket.get_or_insert_with(|| name.to_owned()) != name {
                return Err("native S3 requires one target bucket".to_owned());
            }
            Ok(())
        };
        let shares = if let Some(integrity) = integrity {
            let origin = integrity.origin.take();
            let (shares, selected) = plan.scatter_manifest(source, origin.as_ref(), |record| {
                check()?;
                record.path(&mut path);
                one_bucket(&path)
            })?;
            integrity.selected = Some(selected);
            shares
        } else {
            let file =
                spt_data::open_inventory(source).map_err(|_| "cannot open controller inventory")?;
            plan.scatter_checked(file, cancel, |index, row| {
                check()?;
                if (self.buckets || self.listed)
                    && let Some(items) = &self.lists[0]
                {
                    items.preview_path(Some((index, row)), &mut path)?;
                    if self.buckets {
                        one_bucket(&path)?;
                    }
                    if self.listed {
                        let name = driver::listed_name(&path, self.mock_root.as_deref());
                        if name.is_empty() {
                            return Err(
                                "an item.output.file cannot list an object without a name".into()
                            );
                        }
                        check_listed(name, self.op)?;
                    }
                }
                Ok(())
            })?
        };
        Ok([Some(shares), None])
    }

    /// Split the lists of a mixed step.
    pub fn scatter_mixed(
        &self,
        plan: &LinearPlan<'_>,
        cancel: &AtomicBool,
        check: Check<'_>,
    ) -> Result<Shares, String> {
        let mut all = [None, None];
        for (n, (source, items)) in self.files.iter().zip(&self.lists).enumerate() {
            let Some((source, items)) = source.as_ref().zip(items.as_ref()) else {
                continue;
            };
            let deletes = n == 1;
            let shares = plan.scatter_existing(source, items, cancel, |path| {
                check()?;
                if self.buckets {
                    driver::bucket_name(path)?;
                }
                Ok(())
            });
            let shares = shares.map_err(|reason| match check() {
                Err(stopped) => stopped,
                Ok(()) => mixed::unusable(deletes, reason),
            })?;
            let mut empty = shares.iter().map(|share| share.description().rows == 0);
            if !deletes && self.each_reads && empty.any(|share| share) {
                return Err(mixed::NO_POOL.into());
            }
            if deletes && empty.all(|share| share) {
                return Err(mixed::NO_DELETES.into());
            }
            all[n] = Some(shares);
        }
        Ok(all)
    }
}
