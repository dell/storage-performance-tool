//! Size each driver's NIC pools from operation shape before combining
//! concurrent drivers. Unknown contributions never erase known costs.
use super::{Budget, mapping_bytes};
use serde::{Deserialize, Serialize};

const MIN_CLASS: u64 = 1 << 20;
const MAX_CLASS: u64 = 1 << 30;
const OVERFLOW: &str = "NIC pool demand overflow";
type Result<T> = std::result::Result<T, &'static str>;

#[derive(Debug, Deserialize)]
pub struct Request {
    pub steps: Vec<Step>,
}
#[derive(Debug, Deserialize)]
pub struct Step {
    pub id: String,
    pub drivers: Vec<Workload>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Workload {
    pub concurrency: u32,
    #[serde(default)]
    pub threshold_bytes: u64,
    #[serde(default)]
    pub multipart_objects: u32,
    #[serde(default)]
    pub multipart_parts: u32,
    pub operations: Vec<Operation>,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Operation {
    pub kind: Kind,
    #[serde(default)]
    pub part_bytes: u64,
    #[serde(default)]
    pub ranged: bool,
    #[serde(default)]
    pub sizes: Sizes,
}
#[derive(Debug, PartialEq, Eq, Copy, Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    #[serde(alias = "CREATE")]
    Create,
    #[serde(alias = "READ")]
    Read,
    #[serde(alias = "OTHER")]
    Other,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sizes {
    #[serde(default)]
    pub source: String,
    pub range: Option<[u64; 2]>,
    pub listed: Option<super::Summary>,
    pub unknown: Option<String>,
}

#[derive(Debug, Serialize, Copy, Clone, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Zero,
    Known,
    Unknown,
}

#[derive(Debug, Serialize)]
pub struct Contribution {
    pub op: &'static str,
    pub demand: State,
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub smallest_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub largest_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_class_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip)]
    count_limit: u64,
}

/// Registration class used both for admission and actual pool allocation.
pub fn registration_size(bytes: u64) -> Result<u64> {
    // Threshold zero admits an empty object. Its token describes zero
    // bytes, but the registration still uses the minimum pool class.
    if bytes > MAX_CLASS {
        return Err("invalid RDMA buffer size");
    }
    Ok(class(bytes))
}

fn class(size: u64) -> u64 {
    size.max(MIN_CLASS).next_power_of_two()
}

impl Operation {
    fn contribution(&self, driver: &Workload) -> Result<Contribution> {
        let mut row = Contribution {
            op: match self.kind {
                Kind::Read => "GET",
                Kind::Create => "PUT",
                Kind::Other => "other",
            },
            demand: State::Zero,
            source: String::new(),
            smallest_bytes: None,
            largest_bytes: None,
            size_class_bytes: None,
            reason: None,
            count_limit: u64::MAX,
        };
        let sizes = &self.sizes;
        let skipped = self.kind == Kind::Other || (self.kind == Kind::Read && self.ranged);
        let bounds = match (&sizes.range, &sizes.listed, &sizes.unknown) {
            (Some(range), None, None) => {
                if range[0] > range[1] || range[1] > i64::MAX as u64 {
                    return Err("invalid NIC pool size range");
                }
                row.source = sizes.source.clone();
                std::slice::from_ref(range)
            }
            (None, Some(summary), None) => {
                row.source = summary.source.clone();
                if !summary.complete {
                    if summary.reason.is_none() || !summary.bounds.is_empty() {
                        return Err("invalid incomplete NIC pool item summary");
                    }
                    if skipped {
                        row.source.clear();
                        return Ok(row);
                    }
                    row.demand = State::Unknown;
                    row.reason = Some(summary.why());
                    return Ok(row);
                }
                summary.checked_bounds()?
            }
            (None, None, reason) => {
                if skipped {
                    return Ok(row);
                }
                row.demand = State::Unknown;
                row.reason = Some(
                    reason
                        .clone()
                        .unwrap_or_else(|| "the workload does not say".into()),
                );
                return Ok(row);
            }
            _ => return Err("conflicting NIC pool size sources"),
        };
        if skipped {
            row.source.clear();
            return Ok(row);
        }
        let part = self.part_bytes;
        let mut lo = u64::MAX;
        let mut hi = 0;
        for &[mut low, mut high] in bounds {
            // A read larger than one part takes the HTTP route. A PUT
            // needs room for a whole part even when its tail is short.
            if part > 0 {
                if self.kind == Kind::Read && low > part {
                    continue;
                }
                low = low.min(part);
                high = high.min(part);
            }
            low = low.max(driver.threshold_bytes);
            high = high.min(MAX_CLASS);
            if low <= high {
                lo = lo.min(low);
                hi = hi.max(high);
            }
        }
        if lo > hi {
            return Ok(row);
        }
        if driver.concurrency == 0 {
            row.demand = State::Unknown;
            row.reason = Some("unlimited concurrency".into());
            return Ok(row);
        }
        if self.kind == Kind::Create
            && part > 0
            && driver.multipart_objects > 0
            && bounds.iter().all(|b| b[0] > part)
        {
            let parts = if driver.multipart_parts > 0 {
                u64::from(driver.multipart_parts)
            } else {
                bounds
                    .iter()
                    .map(|b| b[1].div_ceil(part))
                    .max()
                    .unwrap_or_default()
            };
            // The result is also limited by the (u32) concurrency.
            row.count_limit = parts.saturating_mul(u64::from(driver.multipart_objects));
        }
        row.demand = State::Known;
        row.smallest_bytes = Some(lo);
        row.largest_bytes = Some(hi);
        row.size_class_bytes = Some(class(hi));
        Ok(row)
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NicDemand {
    pub nic: String,
    pub demand: State,
    pub minimum: u64,
    pub cap: u64,
    pub count: u64,
    pub size_class_bytes: u64,
    pub need_bytes: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DriverDemand {
    pub demand: State,
    pub operations: Vec<Contribution>,
    pub prewarm: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prewarm_skip: Option<&'static str>,
    pub nics: Vec<NicDemand>,
}

impl Workload {
    fn estimate(&self, names: &[String], page: u64) -> Result<DriverDemand> {
        let operations = self
            .operations
            .iter()
            .map(|op| op.contribution(self))
            .collect::<Result<Vec<_>>>()?;
        let largest = operations.iter().filter_map(|op| op.size_class_bytes).max();
        let unknown = operations.iter().any(|op| op.demand == State::Unknown);
        let demand = if largest.is_some() {
            State::Known
        } else if unknown {
            State::Unknown
        } else {
            State::Zero
        };
        let size_class_bytes = largest.unwrap_or_default();
        let mapped = if largest.is_some() {
            mapping_bytes(size_class_bytes, page)?
        } else {
            0
        };
        let known = operations.iter().filter(|op| op.demand == State::Known);
        let limit = known
            .clone()
            .map(|op| op.count_limit)
            .max()
            .unwrap_or_default();
        let spans = known
            .filter_map(|op| op.smallest_bytes)
            .any(|s| class(s) != size_class_bytes);
        let permits = u64::from(self.concurrency);
        let n = names.len() as u64;
        let prewarm_skip = if demand == State::Zero {
            Some("no demand")
        } else if unknown {
            Some("its demand is unknown")
        } else if spans {
            Some("its sizes span size classes")
        } else if permits < n {
            Some("the shared mode")
        } else {
            None
        };
        let mut nics = Vec::with_capacity(names.len());
        for (index, nic) in names.iter().enumerate() {
            let minimum = if permits < n {
                permits
            } else {
                permits / n + u64::from((index as u64) < permits % n)
            };
            let cap = if permits == 0 { 256 } else { minimum + 1 };
            let count = minimum.min(limit);
            let need_bytes = mapped.checked_mul(count).ok_or(OVERFLOW)?;
            nics.push(NicDemand {
                nic: nic.clone(),
                demand,
                minimum,
                cap,
                count,
                size_class_bytes,
                need_bytes,
            });
        }
        Ok(DriverDemand {
            demand,
            operations,
            prewarm: prewarm_skip.is_none(),
            prewarm_skip,
            nics,
        })
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StepDemand {
    pub id: String,
    pub pools_need_bytes: u64,
    pub prewarm_resident_bytes: u64,
    pub known: bool,
    pub partial: bool,
    pub unknown: Vec<String>,
    pub drivers: Vec<DriverDemand>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Demand {
    pub steps: Vec<StepDemand>,
    pub peak_bytes: u64,
    pub required_budget_bytes: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Shortfall<'a> {
    pub step: &'a str,
    pub driver: Option<usize>,
    pub nic: Option<&'a str>,
    pub need_bytes: u64,
    pub budget_bytes: u64,
}

impl Request {
    pub fn estimate(&self, names: &[String], page: u64) -> Result<Demand> {
        use std::collections::HashSet;
        if names.is_empty()
            || names.iter().any(String::is_empty)
            || names.iter().collect::<HashSet<_>>().len() != names.len()
            || !page.is_power_of_two()
        {
            return Err("invalid NIC pool layout");
        }
        let mut report = Demand {
            steps: vec![],
            peak_bytes: 0,
            required_budget_bytes: 0,
        };
        // Bound the expansion of an inspection request across devices.
        let mut remaining = 65536usize;
        for step in &self.steps {
            let mut total = 0u64;
            let mut required = 0u64;
            let mut resident = 0u64;
            let mut unknown = vec![];
            let mut drivers = vec![];
            let mut known = false;
            for driver in &step.drivers {
                remaining = remaining
                    .checked_sub(names.len())
                    .ok_or("too many NIC pool entries")?;
                let row = driver.estimate(names, page)?;
                for op in &row.operations {
                    if let Some(reason) = &op.reason {
                        unknown.push(format!("{}: {reason}", op.op));
                    }
                }
                known |= row.demand == State::Known;
                // A driver splits its allocation equally. Reserve enough
                // for its largest NIC on each NIC, then add concurrent drivers.
                let mut largest = 0;
                for nic in &row.nics {
                    total = total.checked_add(nic.need_bytes).ok_or(OVERFLOW)?;
                    if row.prewarm {
                        resident = resident.checked_add(nic.need_bytes).ok_or(OVERFLOW)?;
                    }
                    largest = largest.max(nic.need_bytes);
                }
                let allocation = largest.checked_mul(names.len() as u64).ok_or(OVERFLOW)?;
                required = required.checked_add(allocation).ok_or(OVERFLOW)?;
                drivers.push(row);
            }
            report.peak_bytes = report.peak_bytes.max(total);
            report.required_budget_bytes = report.required_budget_bytes.max(required);
            report.steps.push(StepDemand {
                id: step.id.clone(),
                pools_need_bytes: required,
                prewarm_resident_bytes: resident,
                known,
                partial: known && !unknown.is_empty(),
                unknown,
                drivers,
            });
        }
        Ok(report)
    }
}

impl Demand {
    pub fn shortfalls(&self, budget: Budget) -> Vec<Shortfall<'_>> {
        let mut issues = vec![];
        let budget_bytes = budget.budget_bytes;
        for step in &self.steps {
            for (index, driver) in step.drivers.iter().enumerate() {
                let Some(share) = budget_bytes.checked_div(driver.nics.len() as u64) else {
                    continue;
                };
                for nic in &driver.nics {
                    if nic.need_bytes > share {
                        issues.push(Shortfall {
                            step: &step.id,
                            driver: Some(index),
                            nic: Some(&nic.nic),
                            need_bytes: nic.need_bytes,
                            budget_bytes: share,
                        });
                    }
                }
            }
            if step.pools_need_bytes > budget_bytes {
                issues.push(Shortfall {
                    step: &step.id,
                    driver: None,
                    nic: None,
                    need_bytes: step.pools_need_bytes,
                    budget_bytes,
                });
            }
        }
        issues
    }
}
