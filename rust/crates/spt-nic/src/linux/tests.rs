use super::*;
use std::os::unix::fs::symlink;

fn put(root: &Path, file: &str, value: &str) {
    let path = root.join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, value).unwrap();
}

#[test]
fn fake_sysfs_links_ports_routes_and_gids() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let slot = root.join("sys/devices/pci0000:00/0000:0c:00.1");
    fs::create_dir_all(slot.join("infiniband/mlx5_0")).unwrap();
    put(&slot, "numa_node", "1");
    for name in ["eth10", "eth2", "vlan3", "bond1"] {
        let dir = root.join("sys/class/net").join(name);
        put(&dir, "type", "1");
        put(&dir, "operstate", "unknown");
        put(&dir, "carrier", "1");
        put(&dir, "flags", "0x1003");
        put(&dir, "speed", "-1");
        if name.starts_with("eth") {
            symlink(&slot, dir.join("device")).unwrap();
        }
    }
    put(root, "sys/class/net/vlan3/uevent", "DEVTYPE=vlan");
    put(root, "sys/class/net/vlan3/lower_eth2", "");
    put(root, "sys/class/net/bond1/bonding/slaves", "eth10");
    put(
        root,
        "sys/class/net/bond1/bonding/xmit_hash_policy",
        "layer2 0",
    );
    symlink("../bond1", root.join("sys/class/net/eth10/master")).unwrap();
    put(root, "sys/class/net/bonding_masters", "");
    put(root, "proc/sys/net/ipv4/conf/all/arp_ignore", "1");
    put(
        root,
        "proc/net/route",
        "Iface Destination Gateway Flags RefCnt Use Metric Mask\neth2 007100CB 010200C0 0003 0 0 10 00FFFFFF\neth10 00000000 00000000 0001 0 0 0 00000000\n",
    );
    let ib = root.join("sys/class/infiniband/mlx5_0");
    let driver = root.join("sys/bus/pci/drivers/mlx5_core");
    fs::create_dir_all(&driver).unwrap();
    fs::create_dir_all(ib.join("device")).unwrap();
    symlink(driver, ib.join("device/driver")).unwrap();
    let port = ib.join("ports/1");
    put(&port, "state", "4: ACTIVE");
    put(&port, "link_layer", "Ethernet");
    put(&port, "gids/3", "0000:0000:0000:0000:0000:ffff:c000:020b");
    put(&port, "gids/1", "fe80::1");
    put(&port, "gid_attrs/types/3", "RoCE v2");
    put(&port, "gid_attrs/ndevs/3", "eth2");
    let mut addresses = HashMap::new();
    addresses.insert("eth2".to_string(), vec!["192.0.2.11/24".parse().unwrap()]);
    let linked = root.join("alias");
    symlink(root, &linked).unwrap();
    let inv = snapshot(&linked, addresses).unwrap();
    assert_eq!(inv.nics.len(), 4);
    let [bond, physical, member, vlan] = inv.nics.as_slice() else {
        panic!()
    };
    assert_eq!(physical.name, "eth2");
    assert_eq!(physical.port.as_deref(), Some("0000:0c:00.1/0"));
    assert_eq!(physical.port, vlan.port);
    assert_eq!(vlan.rdma_device.as_deref(), Some("mlx5_0"));
    assert_eq!(member.bond_master.as_deref(), Some("bond1"));
    assert_eq!(bond.bond_hash_policy.as_deref(), Some("layer2"));
    assert!(
        inv.nics
            .iter()
            .all(|n| n.up && n.numa_node == Some(1) && n.speed_mbps.is_none())
    );
    assert_eq!(inv.routes.len(), 1);
    assert_eq!(inv.routes[0].network.to_string(), "203.0.113.0/24");
    assert_eq!(inv.sysctls.arp_ignore, Some(1));
    let plan = crate::plan(
        &inv,
        &["auto".into()],
        &["192.0.2.100".into()],
        true,
        |_| None,
    );
    assert!(plan.ok, "{:?}", plan.failures);
    assert_eq!(plan.nic_set, ["eth2"]);
    assert_eq!(plan.nics[1].gid_index, Some(3));
    assert_eq!(plan.warnings[0].code, "rdma_dc_unknown");
}

#[test]
fn reads_loopback_with_no_address_conversion_loss() {
    let map = addresses::read().unwrap();
    assert!(
        map.values()
            .flatten()
            .any(|p| p.address == Ipv4Addr::LOCALHOST)
    );
    assert_eq!(addresses::bits(Ipv4Addr::new(255, 0, 255, 0)), None);
}
