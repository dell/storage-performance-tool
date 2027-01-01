//! Process-wide NIC pool limits in mapped bytes. Includes every page
//! through unmap, independently of the number of bytes transferred.
mod demand;
mod summary;

pub use demand::*;
use serde::Serialize;
use std::sync::Arc;
pub use summary::{Reason, Summary};

const RESERVE_BYTES: u64 = 4 << 30;

#[derive(Debug, Copy, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Capacity {
    pub mem_total_bytes: u64,
    #[serde(serialize_with = "limit_or_unlimited")]
    pub cgroup_limit_bytes: Option<u64>,
}

#[derive(Debug, Copy, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Budget {
    #[serde(flatten)]
    pub capacity: Capacity,
    pub bytes: u64,
    pub source: &'static str,
    pub reserve_bytes: u64,
    pub budget_bytes: u64,
}

fn limit_or_unlimited<S: serde::Serializer>(limit: &Option<u64>, s: S) -> Result<S::Ok, S::Error> {
    match limit {
        Some(bytes) => s.serialize_u64(*bytes),
        None => s.serialize_i64(-1),
    }
}

impl Capacity {
    /// An absent limit means the cgroup chain was verified unlimited.
    /// Failure to read it must be reported by the capacity probe.
    pub fn budget(self, requested: Option<u64>) -> Result<Budget, &'static str> {
        let mut bytes = self.mem_total_bytes;
        let mut source = "MemTotal";
        if let Some(limit) = self.cgroup_limit_bytes
            && limit < bytes
        {
            bytes = limit;
            source = "cgroup";
        }
        let reserve_bytes = RESERVE_BYTES.min(bytes.div_ceil(2));
        let budget_bytes = requested.unwrap_or(bytes / 2);
        if budget_bytes == 0 || budget_bytes > bytes - reserve_bytes {
            return Err("NIC pool budget must be positive and fit after the non-pool reserve");
        }
        Ok(Budget {
            capacity: self,
            bytes,
            source,
            reserve_bytes,
            budget_bytes,
        })
    }
}

/// Drivers that work at the same time, and so divide the budget of a process.
#[derive(Clone, Debug)]
pub struct Group {
    id: Arc<()>,
    parts: u64,
}

impl Group {
    /// `users` of the drivers need buffers.
    pub fn new(users: usize) -> Self {
        Self {
            id: Arc::default(),
            parts: users.max(1) as u64,
        }
    }

    pub fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.id, &other.id)
    }

    /// What each user gets of `bytes`.
    pub fn part(&self, bytes: u64) -> u64 {
        bytes / self.parts
    }
}

/// The unit of a charge is one mapping, including its unused tail.
pub fn mapping_bytes(bytes: u64, page_size: u64) -> Result<u64, &'static str> {
    if !page_size.is_power_of_two() || bytes == 0 {
        return Err("invalid NIC pool mapping size");
    }
    bytes
        .div_ceil(page_size)
        .checked_mul(page_size)
        .ok_or("NIC pool mapping size overflow")
}

#[cfg(test)]
mod tests {
    use super::*;
    const GIB: u64 = 1 << 30;

    #[test]
    fn default_and_override_preserve_non_pool_memory() {
        let host = Capacity {
            mem_total_bytes: 32 * GIB,
            cgroup_limit_bytes: None,
        };
        assert_eq!(host.budget(None).unwrap().budget_bytes, 16 * GIB);
        assert!(host.budget(Some(0)).is_err());
        assert!(host.budget(Some(28 * GIB)).is_ok());
        assert!(host.budget(Some(28 * GIB + 1)).is_err());
        let constrained = Capacity {
            cgroup_limit_bytes: Some(3 * GIB + 1),
            ..host
        };
        let budget = constrained.budget(None).unwrap();
        assert_eq!(budget.source, "cgroup");
        assert_eq!(budget.budget_bytes, 3 * GIB / 2);
        assert_eq!(budget.reserve_bytes, 3 * GIB / 2 + 1);
        assert!(constrained.budget(Some(budget.budget_bytes + 1)).is_err());
        assert!(constrained.budget(Some(1)).is_ok());
        assert!(
            Capacity {
                cgroup_limit_bytes: Some(0),
                ..host
            }
            .budget(None)
            .is_err()
        );
        let larger = Capacity {
            cgroup_limit_bytes: Some(64 * GIB),
            ..host
        };
        assert_eq!(larger.budget(None).unwrap().source, "MemTotal");
    }

    #[test]
    fn charges_whole_pages_with_checked_arithmetic() {
        assert_eq!(mapping_bytes(4096, 4096), Ok(4096));
        assert_eq!(mapping_bytes(4097, 4096), Ok(8192));
        assert_eq!(mapping_bytes(1 << 20, 2 << 20), Ok(2 << 20));
        for (size, page) in [(u64::MAX, 4096), (0, 4096), (1, 0), (1, 3000)] {
            assert!(mapping_bytes(size, page).is_err());
        }
    }
}
