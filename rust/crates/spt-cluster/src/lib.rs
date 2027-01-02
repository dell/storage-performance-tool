//! Entry Node configuration slicing and authenticated worker sessions.
//! A slice contains private engine settings. Only log Config::redacted().
pub mod fleet;
pub mod inventory;
mod nodes;
pub mod session;

use nodes::Nodes;
pub use nodes::{admitted, override_key, participant_interfaces, step_interfaces};
use serde_json::json;
use spt_config::Config;

/// An immutable plan over the resolved step. Keep only one copy of the
/// source tree, even when every worker shares every storage endpoint.
pub struct LinearPlan<'a> {
    base: &'a Config,
    nodes: Nodes,
    count: Split,
    failures: Split,
    bytes: Split,
    rate: f64,
    serial: Option<(i64, i32)>,
    random_seeds: Vec<i64>,
    slice_endpoints: bool,
}

/// Use the same contiguous endpoint groups for planning and verification.
/// With coprime counts every participant sees the entire list.
pub fn endpoint_slice<T>(endpoints: &[T], participants: usize, index: usize) -> &[T] {
    assert!(index < participants);
    let (mut groups, mut m) = (participants, endpoints.len());
    while m != 0 {
        (groups, m) = (m, groups % m);
    }
    let width = endpoints.len() / groups;
    let start = index / (participants / groups) * width;
    &endpoints[start..start + width]
}

impl<'a> LinearPlan<'a> {
    /// Call after resolving the step id and overlays, before worker startup.
    /// The caller still validates each participant's driver and runtime limits.
    pub fn new(base: &'a Config) -> Result<Self, &'static str> {
        Self::plan(base, once_each(base.values()), None)
    }

    /// The same for a mixed step, whose count is about several operations.
    pub fn mixed(base: &'a Config) -> Result<Self, &'static str> {
        Self::plan(base, false, None)
    }

    /// The same for a load of a pipeline, which gets its objects from those
    /// `before` it.
    pub fn after(base: &'a Config, before: &[Self]) -> Result<Self, &'static str> {
        let Some(first) = before.first() else {
            return Self::new(base);
        };
        let mut counts = before.iter().filter(|load| load.count.total > 0);
        let room = counts.next().map(|load| {
            let room = load.count.parts.clone();
            counts.fold(room, |room, load| {
                let both = room.iter().zip(&load.count.parts);
                both.map(|(a, b)| *a.min(b)).collect()
            })
        });
        Self::plan(base, has_list(first.base.values()), room)
    }

    /// The count is `balanced` if the participants get the objects in turn. A
    /// participant has no more of them than `room` says.
    fn plan(
        base: &'a Config,
        balanced: bool,
        room: Option<Vec<u64>>,
    ) -> Result<Self, &'static str> {
        let v = base.values();
        let mut nodes = Nodes::parse(v)?;
        let op = &v["load"]["op"];
        let limit = &op["limit"];
        let total = limit["count"].as_u64().ok_or("invalid operation count")?;
        let exact = v["storage"]["integrity"]["output"]["requireExactCount"] == true;
        if exact && !spt_core::in_metadata_mode(v) {
            return Err("exact output requires metadata integrity mode");
        }
        if exact && total > 0 && total < nodes.names.len() as u64 {
            nodes.names.truncate(total as usize);
        }
        let n = nodes.names.len() as u64;
        if n > 1
            && v["load"]["step"]["id"]
                .as_str()
                .is_none_or(|id| id.trim().is_empty())
        {
            return Err("resolve load.step.id before distribution");
        }
        if total > 0 && total < n {
            return Err("operation count is below the Engine Participant count");
        }
        let balanced = exact || balanced || empty_tail(total, n);
        let mut count = Split::new(total, n, balanced);
        if total > 0
            && let Some(room) = room.filter(|room| room.len() as u64 == n)
        {
            count.fit(&room);
        }
        let failures = limit["fail"]["count"]
            .as_u64()
            .ok_or("invalid failure limit")?;
        let size = &v["load"]["step"]["limit"]["size"];
        let bytes = size
            .as_i64()
            .and_then(|n| u64::try_from(n).ok())
            .or_else(|| spt_core::size::parse_engine(size.as_str()?))
            .ok_or("invalid step size limit")?;
        // Zero means disabled. Never turn a safety bound off for just the tail.
        if empty_tail(failures, n) || empty_tail(bytes, n) {
            return Err("failure or size limit would leave a participant unbounded");
        }
        let rate = limit["rate"].as_f64().ok_or("invalid operation rate")?;
        if rate < 0. || (rate > 0. && rate / n as f64 == 0.) {
            return Err("invalid per-participant operation rate");
        }
        let naming = &v["item"]["naming"];
        // The native item generator treats a null naming type as random.
        let naming_type = naming["type"].as_str().unwrap_or("random");
        let serial = if n > 1 && naming_type.eq_ignore_ascii_case("serial") {
            let seed = naming["seed"].as_i64().ok_or("invalid serial seed")?;
            let step = naming["step"].as_i64().ok_or("invalid serial step")?;
            let stride = step
                .checked_mul(n as i64)
                .and_then(|s| i32::try_from(s).ok())
                .filter(|s| *s != 0)
                .ok_or("invalid distributed serial stride")?;
            Some((seed, stride))
        } else {
            None
        };
        // Preserve the input semantics of each generator while sending only
        // resolved numeric seeds. Materializing a slice must be repeatable.
        let mut random_seeds = Vec::new();
        if n > 1 && naming_type.eq_ignore_ascii_case("random") {
            // A null seed asks the local generator to choose a new number
            // each time it opens. That is not a replayable distributed plan.
            let seed = naming["seed"].as_i64().ok_or("invalid random seed")?;
            if base.uses_default_naming_seed() {
                let first = 1 + seed.rem_euclid(i64::MAX - n as i64 + 1);
                random_seeds.extend((0..n as i64).map(|i| first + i));
            } else {
                for _ in 0..n {
                    let Some(seed) = base
                        .evaluate_explicit_seed()
                        .map_err(|_| "invalid participant naming seed")?
                    else {
                        // A literal remains unchanged in the base configuration.
                        break;
                    };
                    random_seeds.push(seed);
                }
            }
        }
        let endpoints = &v["storage"]["net"]["node"];
        let mut slice_endpoints = false;
        if endpoints["slice"] == true {
            // The slices do not say any more that they are some.
            if spt_core::selects_endpoint(v) {
                return Err(
                    "storage.net.node.slice (--slice-endpoints) cannot be combined with a storage.net.endpoint.selection",
                );
            }
            let addrs = endpoints["addrs"]
                .as_array()
                .ok_or("invalid storage endpoints")?;
            // Java leaves a single endpoint untouched, including the blank
            // placeholder accepted by drivers that do not need an endpoint.
            if addrs.len() > 1 {
                if addrs.iter().any(|addr| {
                    addr.as_str()
                        .is_none_or(|s| s.trim().is_empty() || s.contains(','))
                }) {
                    return Err("invalid storage endpoints");
                }
                slice_endpoints = true;
            }
        }
        Ok(Self {
            base,
            nodes,
            count,
            failures: Split::new(failures, n, false),
            bytes: Split::new(bytes, n, false),
            rate: rate / n as f64,
            serial,
            random_seeds,
            slice_endpoints,
        })
    }

    /// Entry Node first, followed by participating workers in configured order.
    /// The settings of all of them together.
    pub fn base(&self) -> &Config {
        self.base
    }

    pub fn participants(&self) -> &[String] {
        &self.nodes.names
    }

    /// Whether an explicit expression chose the naming seeds. Planning the
    /// same step again can then give other seeds.
    pub fn draws_seeds(&self) -> bool {
        !self.random_seeds.is_empty() && !self.base.uses_default_naming_seed()
    }

    /// Materialize a single private slice. Do not send until the entire plan
    /// has passed preflight and the worker session has been authenticated.
    pub fn slice(&self, index: usize) -> Result<Config, String> {
        let name = self
            .participants()
            .get(index)
            .ok_or("invalid participant index")?;
        self.slice_with(
            index,
            self.nodes.overrides.get(name).unwrap_or(&self.nodes.step),
        )
    }

    /// The slice at `index` for a host with this NIC Set. Apart from its
    /// seed, a slice depends on nothing else of the host or of the others.
    pub fn slice_with(&self, index: usize, interfaces: &[String]) -> Result<Config, String> {
        let n = self.participants().len();
        if index >= n {
            return Err("invalid participant index".into());
        }
        let mut slice = self.base.for_participant(interfaces);
        let mut changes = json!({});
        if self.base.values()["storage"]["net"]["node"]["slice"] == true {
            // Slicing belongs to the controller, including a one-node group.
            changes["storage-net-node-slice"] = json!(false);
        }
        if index == 0 {
            changes["output-metrics-average-period"] = json!("0s");
        }
        if n > 1 {
            changes["load-step-idAutoGenerated"] = json!(false);
            changes["load-op-limit-count"] = json!(self.count.at(index));
            changes["load-op-limit-fail-count"] = json!(self.failures.at(index));
            changes["load-op-limit-rate"] = json!(self.rate);
            if self.bytes.total > 0 {
                changes["load-step-limit-size"] = json!(self.bytes.at(index));
            }
            if let Some((seed, stride)) = self.serial {
                let offset = (i64::from(stride) / n as i64) * index as i64;
                changes["item-naming-step"] = json!(stride);
                changes["item-naming-seed"] = json!(seed.wrapping_add(offset));
            } else if let Some(seed) = self.random_seeds.get(index) {
                changes["item-naming-seed"] = json!(seed);
            }
            if let Some(first) = self.first_table(index) {
                changes["item-naming-type"] = json!("serial");
                changes["item-naming-step"] = json!(1);
                changes["item-naming-seed"] = json!(first);
            }
            if self.slice_endpoints {
                let endpoints = self.base.values()["storage"]["net"]["node"]["addrs"]
                    .as_array()
                    .ok_or("invalid storage endpoints")?;
                let part = endpoint_slice(endpoints, n, index);
                if part.len() != endpoints.len() {
                    changes["storage-net-node-addrs"] = json!(part);
                }
            }
        }
        slice.merge(&changes)?;
        Ok(slice)
    }

    /// The first table that a participant creates for a measurement of the
    /// catalog. The step numbers them, and its table bucket has to have each
    /// of them, so the participants follow each other.
    fn first_table(&self, index: usize) -> Option<u64> {
        let v = self.base.values();
        let tables = &v["storage"]["s3tables"];
        if !spt_core::uses_tables(v) || tables["opMode"] != "catalogSeed" {
            return None;
        }
        let naming = &v["item"]["naming"];
        let serial = naming["type"].as_str();
        let serial = serial.is_some_and(|kind| kind.eq_ignore_ascii_case("serial"));
        let first = naming["seed"].as_u64().filter(|_| serial).unwrap_or(0);
        let before = if self.count.total > 0 {
            (0..index).map(|index| self.count.at(index)).sum()
        } else {
            // Nobody knows how far each of them gets.
            let all = tables["namespaceCount"].as_u64()? * tables["tablesPerNamespace"].as_u64()?;
            all / self.participants().len() as u64 * index as u64
        };
        Some(first + before)
    }
}

fn has_list(v: &serde_json::Value) -> bool {
    let input = &v["item"]["input"];
    let given = |name: &str| input[name].as_str().is_some_and(|s| !s.is_empty());
    given("file") || given("path")
}

/// Whether the load has one operation for each object of a list. The
/// participants get its rows in turn, so only a balanced count has as many
/// operations as rows for each of them. With Java's split some rows could stay
/// without their turn.
fn once_each(v: &serde_json::Value) -> bool {
    let op = &v["load"]["op"];
    let lists = op["type"]
        .as_str()
        .is_some_and(|op| op.eq_ignore_ascii_case("list"));
    let delete = &op["delete"];
    let batches = delete["standalone"] == true && delete["batchSize"] != 1;
    let repeats = op["recycle"]["mode"] == true || op["randomItems"] == true;
    has_list(v) && !lists && !batches && !repeats
}

fn empty_tail(total: u64, n: u64) -> bool {
    total > 0 && (n - 1) * total.div_ceil(n) >= total
}

// Java's ceiling split keeps the original shares whenever every slice
// gets work. For exact output, a list whose objects get one operation each or
// an empty tail the first r slices get q+1.
struct Split {
    total: u64,
    parts: Vec<u64>,
}

impl Split {
    fn new(total: u64, n: u64, balanced: bool) -> Self {
        let part = |i| {
            if balanced {
                total / n + u64::from(i < total % n)
            } else {
                let share = total.div_ceil(n);
                share.min(total.saturating_sub(share.saturating_mul(i)))
            }
        };
        Self {
            total,
            parts: (0..n).map(part).collect(),
        }
    }

    fn at(&self, index: usize) -> u64 {
        self.parts[index]
    }

    /// Give no participant an operation for which it cannot have an object as
    /// long as others can. Each of them gets at most as many as `room` says.
    fn fit(&mut self, room: &[u64]) {
        let all: u64 = room.iter().sum();
        if self.total >= all {
            let more = Self::new(self.total - all, room.len() as u64, true);
            self.parts = room.iter().zip(more.parts).map(|(a, b)| a + b).collect();
            return;
        }
        let mut left = 0;
        for (part, room) in self.parts.iter_mut().zip(room) {
            left += part.saturating_sub(*room);
            *part = (*part).min(*room);
        }
        for (part, room) in self.parts.iter_mut().zip(room) {
            let more = left.min(room - *part);
            (*part, left) = (*part + more, left - more);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn splits_conserve_totals_without_disabled_slices() {
        for n in 1..=32 {
            for total in (n..=500).chain([i64::MAX as u64, (1u64 << 53) + 1]) {
                for balanced in [true, empty_tail(total, n)] {
                    let split = Split::new(total, n, balanced);
                    let parts = (0..n).map(|i| split.at(i as usize));
                    assert!(parts.clone().all(|v| v > 0));
                    assert_eq!(parts.sum::<u64>(), total);
                }
            }
        }
    }
}
