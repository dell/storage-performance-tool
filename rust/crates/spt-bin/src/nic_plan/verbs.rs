//! Check the selected Linux uverbs nodes using the worker's own permissions.
//! Verify DC target creation on each planned route, without registering
//! buffers, changing limits or connecting to a storage endpoint.
use rustix::{
    fs::{OFlags, major, minor},
    process::{Resource, getrlimit},
};
use spt_nic::{Inventory, Plan};
use std::{
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
    path::Path,
};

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
        let runtime = std::rc::Rc::new(runtime);
        let denied = probe(plan, inventory, |nic, gid| {
            if !accessible(Path::new("/"), &gid.device) {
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
        accessible(Path::new("/"), &gid.device).then_some(0)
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
        let selected = plan
            .nics
            .iter()
            .find(|choice| &choice.name == name && choice.used);
        let route = inventory
            .nics
            .iter()
            .find(|nic| &nic.name == name)
            .and_then(|nic| {
                let choice = selected?;
                let device = inventory.device(nic)?;
                nic.gids.iter().find(|gid| {
                    gid.device == device.name
                        && gid.roce_v2
                        && gid.port == 1
                        && Some(gid.index) == choice.gid_index
                        && Some(gid.address) == choice.address
                })
            });
        let Some((device, mtu)) =
            route.and_then(|gid| open(name, gid).map(|mtu| (&gid.device, mtu)))
        else {
            denied.push(name.clone());
            continue;
        };
        if mtu != 0
            && let Some(dev) = inventory
                .rdma_devices
                .iter_mut()
                .find(|d| &d.name == device)
        {
            dev.dc_supported = Some(true);
            dev.active_mtu = Some(mtu);
        }
    }
    plan.refresh_devices(inventory);
    denied
}

fn accessible(root: &Path, device: &str) -> bool {
    let Ok(nodes) = fs::read_dir(root.join("sys/class/infiniband_verbs")) else {
        return false;
    };
    nodes.flatten().any(|entry| {
        let name = entry.file_name();
        let Some(suffix) = name.to_str().and_then(|s| s.strip_prefix("uverbs")) else {
            return false;
        };
        if suffix.is_empty() || !suffix.bytes().all(|c| c.is_ascii_digit()) {
            return false;
        }
        let dir = entry.path();
        if !fs::read_to_string(dir.join("ibdev")).is_ok_and(|s| s.trim() == device) {
            return false;
        }
        let Ok(expected) = fs::read_to_string(dir.join("dev")) else {
            return false;
        };
        let same_device = |metadata: fs::Metadata| {
            metadata.file_type().is_char_device()
                && format!("{}:{}", major(metadata.rdev()), minor(metadata.rdev()))
                    == expected.trim()
        };
        let path = root.join("dev/infiniband").join(name);
        if !fs::symlink_metadata(&path).is_ok_and(same_device) {
            return false;
        }
        fs::File::options()
            .read(true)
            .write(true)
            .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY).bits() as i32)
            .open(path)
            .and_then(|file| file.metadata())
            .is_ok_and(same_device)
    })
}

#[test]
fn ordinary_files_and_missing_devices_are_not_uverbs_access() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    assert!(!accessible(path, "fixture"));
    let dir = path.join("sys/class/infiniband_verbs/uverbs0");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("ibdev"), "fixture\n").unwrap();
    fs::write(dir.join("dev"), "0:0\n").unwrap();
    fs::create_dir_all(path.join("dev/infiniband")).unwrap();
    fs::write(path.join("dev/infiniband/uverbs0"), "").unwrap();
    assert!(!accessible(path, "fixture"));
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
