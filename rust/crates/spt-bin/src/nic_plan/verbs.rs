//! Check the selected Linux uverbs nodes using the worker's own permissions.
//! Verify DC target creation on each planned route, without registering
//! buffers, changing limits or connecting to a storage endpoint.
use rustix::process::{Resource, getrlimit};
use spt_nic::{Inventory, Plan, linux::uverbs_accessible};

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Access {
    runtime: bool,
    memlock_bytes: u64,
    denied: Vec<String>,
}

pub(super) fn check(plan: &mut Plan, inventory: &mut Inventory) -> Access {
    #[cfg(all(
        feature = "rdma",
        target_env = "gnu",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    if let Ok(runtime) = spt_driver_rdma::Runtime::load() {
        let runtime = std::sync::Arc::new(runtime);
        let denied = probe(plan, inventory, |nic, gid| {
            if !uverbs_accessible(&gid.device) {
                return None;
            }
            let target = runtime.target(nic, gid).ok()?;
            let mtu = target.active_mtu();
            target.close().ok()?;
            Some(mtu)
        });
        return Access {
            runtime: true,
            memlock_bytes: getrlimit(Resource::Memlock).current.unwrap_or(u64::MAX),
            denied,
        };
    }
    // A minimal build can still diagnose device permissions.
    let denied = probe(plan, inventory, |_, gid| {
        uverbs_accessible(&gid.device).then_some(0)
    });
    Access {
        runtime: false,
        memlock_bytes: getrlimit(Resource::Memlock).current.unwrap_or(u64::MAX),
        denied,
    }
}

// Resolve only the GID selected by this plan. Report capabilities on a
// successful live probe, leaving unmeasured devices unknown.
fn probe(
    plan: &mut Plan,
    inventory: &mut Inventory,
    mut open: impl FnMut(&str, &spt_nic::Gid) -> Option<u32>,
) -> Vec<String> {
    let mut denied = Vec::new();
    for name in &plan.nic_set {
        let route = plan.selected_gid(inventory, name);
        let Some((device, mtu)) =
            route.and_then(|gid| open(name, gid).map(|mtu| (gid.device.clone(), mtu)))
        else {
            denied.push(name.clone());
            continue;
        };
        if mtu != 0
            && let Some(dev) = inventory.rdma_devices.iter_mut().find(|d| d.name == device)
        {
            dev.dc_supported = Some(true);
            dev.active_mtu = Some(mtu);
        }
    }
    plan.refresh_devices(inventory);
    denied
}

#[test]
fn probe_checks_selected_gid_and_reports_only_observed_devices() {
    let document: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../test-fixtures/nic-plan/sc26-auto-rdma.json"
    ))
    .unwrap();
    let mut inventory: Inventory = serde_json::from_value(document["inventory"].clone()).unwrap();
    for dev in &mut inventory.rdma_devices {
        dev.dc_supported = None;
        dev.active_mtu = None;
    }
    let mut plan = spt_nic::plan(
        &inventory,
        &["auto".into()],
        &["192.0.2.101:9000".into()],
        true,
        |_| None,
    );
    assert!(plan.ok && plan.nic_set.len() > 1);
    let first = plan.nic_set[0].clone();
    let denied = probe(&mut plan, &mut inventory, |name, gid| {
        assert_eq!(gid.port, 1);
        assert!(gid.roce_v2);
        (name != first).then_some(2048)
    });
    assert_eq!(denied, plan.nic_set[..1]);
    assert_eq!(
        plan.warnings
            .iter()
            .filter(|w| w.code == "rdma_dc_unknown")
            .count(),
        1
    );
    assert_eq!(
        plan.warnings
            .iter()
            .filter(|w| w.code == "roce_mtu_low")
            .count(),
        plan.nic_set.len() - 1
    );
    for name in &plan.nic_set {
        let nic = inventory.nics.iter().find(|nic| &nic.name == name).unwrap();
        let device = inventory.device(nic).unwrap();
        assert_eq!(
            device.active_mtu,
            (name != &plan.nic_set[0]).then_some(2048)
        );
    }
    inventory.nics.iter_mut().for_each(|nic| nic.gids.clear());
    assert_eq!(
        probe(&mut plan, &mut inventory, |_, _| panic!(
            "unexpected fallback"
        )),
        plan.nic_set
    );
}
