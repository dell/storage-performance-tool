//! What the results of a run say about its options. None of them is a secret.
use crate::{Environment, Flags, Run, Workload, storage::Target};
use spt_results::Workload as Given;

/// What the last of the engine `args` for an option sets.
pub(super) fn setting<'a>(args: &'a [String], option: &str) -> Option<&'a str> {
    args.iter().rev().find_map(|arg| {
        let value = arg.strip_prefix("--")?.strip_prefix(option)?;
        value.strip_prefix('=')
    })
}

impl Flags {
    /// The parameters of a workload, as far as they are known before its
    /// phases are planned.
    pub(super) fn describe(
        &self,
        env: &Environment,
        run: &Run,
        (workload, target, threads): (Workload, Option<&Target>, u32),
    ) -> Result<Given, String> {
        let text = |text: &Option<String>| text.as_deref().unwrap_or_default().trim().to_owned();
        let tables = workload == Workload::Tables;
        // Objects that are there before the run have a size of their own. The
        // user can know that of those to read.
        let listed = self.items_file.is_some();
        let unknown = self.object_size.is_none();
        let found = match workload {
            Workload::List => true,
            Workload::Delete => listed || self.delete.delete_existing == Some(true),
            Workload::Read => listed && unknown,
            Workload::ReadVerify => unknown,
            Workload::Mixed => {
                let only_used = self.mixed.shares().contains(&("put", 0));
                self.mixed.read_items_file.is_some() && only_used && unknown
            }
            _ => false,
        };
        let mut given = Given {
            run_id: run.id,
            prefix: text(&self.prefix),
            threads: if tables { 0 } else { threads.into() },
            object_size: if tables || found {
                String::new()
            } else {
                self.object_size(workload).to_owned()
            },
            object_count: if tables { 0 } else { self.object_count },
            duration: text(&self.duration),
            range_size: text(&self.range.range_size),
            read_random_objects: self.takes_any_object(),
            ..Given::default()
        };
        if let Some(target) = target {
            self.describe_storage(env, run, target.driver, &mut given)?;
            given.bucket = target.bucket.clone().unwrap_or_default();
            let names = target.several.iter().flat_map(|several| several.names());
            given.bucket_names = names.map(str::to_owned).collect();
            given.bucket_count = target.several.as_ref().map_or(0, |several| several.count());
        }
        if tables {
            given.bucket = self.tables.bucket().into();
            given.s3_driver.clear();
        }
        if workload == Workload::Mixed {
            for (name, share) in self.mixed.shares() {
                let share = u32::try_from(share).unwrap_or_default();
                match name {
                    "get" => given.get_distrib = share,
                    "put" => given.put_distrib = share,
                    "delete" => given.delete_distrib = share,
                    _ => given.stat_distrib = share,
                }
            }
        }
        Ok(given)
    }

    /// Where the storage is, and how requests get there.
    pub(super) fn describe_storage(
        &self,
        env: &Environment,
        run: &Run,
        driver: &str,
        given: &mut Given,
    ) -> Result<(), String> {
        let endpoints = self.given_endpoints(env)?;
        given.endpoints = endpoints.into_iter().map(str::to_owned).collect();
        given.slice_endpoints = self.slice_endpoints;
        given.s3_driver = match driver {
            "s3" => "default".into(),
            name => name.trim_start_matches("s3-").into(),
        };
        let interfaces = setting(&run.engine_args, "storage-net-interfaces");
        let interfaces = interfaces.into_iter().flat_map(|list| list.split(','));
        given.interfaces = interfaces.map(str::to_owned).collect();
        Ok(())
    }
}
