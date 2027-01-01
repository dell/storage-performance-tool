//! What a storage driver counts beside the operations. Only the last row of a
//! step has it, and if there are rows for each operation of a load, only the
//! first of them.
use super::rows_mut;
use crate::driver::paths::Paths;
use serde_json::{Value, json};
use spt_results::DriverStats;

const NAME: &str = "driver_stats";

/// Add to `all` what the driver of a load has counted, which has that many
/// rows.
pub(super) fn add<'a>(all: &mut Value, loads: impl Iterator<Item = (Option<&'a Paths>, usize)>) {
    let mut first = 0;
    for (paths, n) in loads {
        if let Some(stats) = paths.and_then(Paths::counted) {
            rows_mut(all)[first][NAME] = json!(stats);
        }
        first += n;
    }
}

/// The counts in the rows of a worker. None if they are not valid, or not
/// those of the loads that are `expected` to have some.
pub(super) fn read(
    rows: &[Value],
    expected: impl Iterator<Item = (bool, usize)>,
) -> Option<Vec<Option<DriverStats>>> {
    let mut wanted = vec![false; rows.len()];
    let mut first = 0;
    for (counts, n) in expected {
        *wanted.get_mut(first)? = counts;
        first += n;
    }
    let found = rows.iter().zip(wanted).map(|(row, wanted)| {
        let stats = match row.get(NAME) {
            Some(stats) => Some(serde_json::from_value::<DriverStats>(stats.clone()).ok()?),
            None => None,
        };
        let valid = |stats: &DriverStats| !stats.driver.is_empty() && !stats.partial;
        (stats.is_some() == wanted && stats.as_ref().is_none_or(valid)).then_some(stats)
    });
    found.collect()
}

/// The sums of the workers of a step, for each of its rows.
#[derive(Default)]
pub(super) struct Fleet(Vec<Option<DriverStats>>);

impl Fleet {
    pub fn add(&mut self, rows: &[Option<DriverStats>]) {
        self.0.resize(self.0.len().max(rows.len()), None);
        for (sum, one) in self.0.iter_mut().zip(rows) {
            let Some(one) = one else { continue };
            let sum = sum.get_or_insert_default();
            sum.add(one);
            *sum.reporting.get_or_insert_default() += 1;
        }
    }

    /// `whole` if no worker is missing.
    pub fn tell(self, all: &mut Value, whole: bool) {
        for (row, stats) in rows_mut(all).iter_mut().zip(self.0) {
            if let Some(stats) = stats {
                row[NAME] = json!(stats);
                // The reader of a live row has no other way to know.
                row[NAME]["partial"] = json!(!whole);
            }
        }
    }
}

/// The counts of a worker in its own rows.
pub(super) fn tell(all: &mut Value, counted: &[Option<DriverStats>]) {
    for (row, stats) in rows_mut(all).iter_mut().zip(counted) {
        if let Some(stats) = stats {
            row[NAME] = json!(stats);
        }
    }
}

#[test]
fn workers_are_summed_row_by_row() {
    let stats = |sent: u64| json!({"driver": "s3-rdma", "counters": {"rdma_requests_sent": sent}, "gauges": {"drivers": 1}});
    let worker = |sent: u64| vec![json!({}), json!({"driver_stats": stats(sent)}), json!({})];
    let expected = || [(false, 1), (true, 2)].into_iter();
    let mut fleet = Fleet::default();
    for sent in [3, 4] {
        fleet.add(&read(&worker(sent), expected()).unwrap());
    }
    let mut all = json!([{}, {}, {}]);
    fleet.tell(&mut all, true);
    let sum = json!({"driver": "s3-rdma", "counters": {"rdma_requests_sent": 7}, "gauges": {"drivers": 2}, "reporting": 2, "partial": false});
    assert_eq!(all, json!([{}, {"driver_stats": sum}, {}]));
    // A worker with other counts than its loads can have is not believed.
    for bad in [
        vec![json!({}); 3],
        vec![json!({"driver_stats": stats(1)}); 3],
        vec![
            json!({}),
            json!({"driver_stats": {"driver": "s3-rdma", "counters": {"a": -1}}}),
            json!({}),
        ],
    ] {
        assert!(read(&bad, expected()).is_none(), "{bad:?}");
    }
}
