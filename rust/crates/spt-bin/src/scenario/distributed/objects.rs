//! The existing objects that a load works on, and who gets which.
use super::*;
use spt_cluster::inventory::Inventory;

pub(super) struct Objects {
    /// The input of the load, and what a mixed step deletes.
    files: [Option<PathBuf>; 2],
    /// Finds the input if no file has it.
    search: Option<Searcher>,
    /// What the log of the step says about that.
    pub notes: Vec<artifacts::Note>,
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
    /// Of `load`, as the first one of `n` participants got it. Every one has the
    /// same files. `v` has the settings of all of them together.
    pub fn of(load: ValidatedLoad, v: &Value, n: usize) -> Result<Self, String> {
        let buckets = load.target.is_some();
        let some = load.mixed.is_none() && !load.random;
        let all = settings::limits(v)?.count.filter(|_| some);
        let random = load.random && !load.is_disabled();
        let search = load.search.map(|search| search.for_workers(all, n));
        let (op, mock_root) = (load.op, load.mock_root);
        let listed = load.output.is_some() && load.integrity.is_none();
        Ok(match load.mixed {
            Some(mixed) => Self {
                search,
                notes: Vec::new(),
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
                    search,
                    notes: Vec::new(),
                    files: [file.map(PathBuf::from), None],
                    lists: [Some(load.items), None],
                    buckets,
                    each_reads: random,
                    op,
                    mock_root,
                    listed,
                }
            }
        })
    }

    pub fn has_input(&self) -> bool {
        self.files[0].is_some() || self.search.is_some()
    }

    /// Look for the input in the storage if it is there.
    fn find(&mut self, check: Check<'_>) -> Result<Option<File>, String> {
        let Some(searcher) = self.search.take() else {
            return Ok(None);
        };
        let search = self.lists[0].as_ref().and_then(ItemPlan::search);
        let search = search.ok_or("a load without a list")?;
        let found = searcher.run(search, &|| check().is_err());
        check()?;
        let found = found?;
        self.notes = found.notes;
        Ok(Some(found.list))
    }

    /// Open the input of the load, which is the only one that uses it.
    pub fn open(&mut self, stop: &dyn Fn() -> bool) -> Result<Items, String> {
        let list = self.lists[0].take().ok_or("a load without a list")?;
        list.open_until(stop).map_err(|e| e.to_string())
    }

    /// Split the input of a load that is not mixed.
    pub fn scatter(
        &mut self,
        plan: &LinearPlan<'_>,
        integrity: Option<&mut integrity::Settings>,
        cancel: &AtomicBool,
        check: Check<'_>,
    ) -> Result<Shares, String> {
        let found = self.find(check)?;
        let source = self.files[0].as_ref();
        if source.is_none() && found.is_none() {
            return Ok([None, None]);
        }
        let mut path = String::new();
        let shares = if let Some((integrity, source)) = integrity.zip(source) {
            let origin = integrity.origin.take();
            let (shares, selected) = plan.scatter_manifest(source, origin.as_ref(), |record| {
                check()?;
                record.path(&mut path);
                driver::bucket_name(&path)?;
                Ok(())
            })?;
            integrity.selected = Some(selected);
            shares
        } else {
            let items = self.lists[0].as_ref().ok_or("a load without a list")?;
            let validate = |path: &str| {
                check()?;
                if self.buckets {
                    driver::bucket_name(path)?;
                }
                if self.listed {
                    let name = driver::listed_name(path, self.mock_root.as_deref());
                    if name.is_empty() {
                        return Err(
                            "an item.output.file cannot list an object without a name".into()
                        );
                    }
                    check_listed(name, self.op)?;
                }
                Ok(())
            };
            match (found, source) {
                (None, Some(source)) => plan.scatter_checked(source, items, cancel, validate)?,
                (found, _) => {
                    let found = found.ok_or("a load without a list")?;
                    plan.enough(plan.scatter_found(found, items, cancel, validate)?)?
                }
            }
        };
        if self.each_reads && shares.iter().any(|share| share.description().rows == 0) {
            return Err(Random::NO_OBJECTS.into());
        }
        Ok([Some(shares), None])
    }

    /// Split the lists of a mixed step.
    pub fn scatter_mixed(
        &mut self,
        plan: &LinearPlan<'_>,
        cancel: &AtomicBool,
        check: Check<'_>,
    ) -> Result<Shares, String> {
        let mut all = [None, None];
        let mut found = self.find(check)?;
        for (n, (source, items)) in self.files.iter().zip(&self.lists).enumerate() {
            let deletes = n == 1;
            let validate = |path: &str| {
                check()?;
                if self.buckets {
                    driver::bucket_name(path)?;
                }
                Ok(())
            };
            let found = found.take_if(|_| !deletes);
            let shares = match (found, source, items) {
                (Some(found), _, Some(items)) => plan.scatter_found(found, items, cancel, validate),
                (None, Some(source), Some(items)) => {
                    plan.scatter_existing(source, items, cancel, validate)
                }
                _ => continue,
            };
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
