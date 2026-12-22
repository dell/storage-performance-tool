use serde_json::Value;
use spt_nic::{Engine, Inventory, Plan, Prefix, Route, natural, plan, report};

const INVENTORY: &str = include_str!("../../../../test-fixtures/nic-plan/sc26-inventory.json");
const RDMA: &str = include_str!("../../../../test-fixtures/nic-plan/sc26-auto-rdma.json");

fn inventory() -> Inventory {
    let fixture: Value = serde_json::from_str(INVENTORY).unwrap();
    serde_json::from_value(fixture["inventory"].clone()).unwrap()
}

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|n| n.to_string()).collect()
}

fn select(inv: &Inventory, interfaces: &[&str], rdma: bool) -> Plan {
    plan(
        inv,
        &names(interfaces),
        &names(&["192.0.2.101:9000"]),
        rdma,
        |_| panic!("unexpected DNS request"),
    )
}

#[test]
fn matches_both_nic_plan_v1_documents() {
    for fixture in [INVENTORY, RDMA] {
        let expected: Value = serde_json::from_str(fixture).unwrap();
        let inv: Inventory = serde_json::from_value(expected["inventory"].clone()).unwrap();
        let selection = expected.get("plan").map(|p| {
            let endpoints = p["endpoints"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["endpoint"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            plan(&inv, &names(&["auto"]), &endpoints, true, |_| {
                panic!("unexpected DNS request")
            })
        });
        let report = report(
            Engine {
                version: "5.17.0",
                revision: "0123456789abcdef0123456789abcdef01234567",
            },
            Some("client-a"),
            &inv,
            selection.as_ref(),
        );
        let actual = serde_json::to_value(report).unwrap();
        for key in [
            "nics",
            "endpoints",
            "groups",
            "ports",
            "warnings",
            "failures",
        ] {
            assert_eq!(actual["plan"][key], expected["plan"][key], "{key}");
        }
        assert_eq!(actual, expected);
    }
}

#[test]
fn explicitly_resolves_once_and_keeps_requested_order() {
    let mut inv = inventory();
    inv.routes.push(Route {
        device: "ens2np0".into(),
        network: "203.0.113.0/24".parse().unwrap(),
    });
    let mut queries = vec![];
    let p = plan(
        &inv,
        &names(&["mlx5_1", "192.0.2.11"]),
        &names(&["example.test:9000", "203.0.113.2"]),
        false,
        |host| {
            queries.push(host.to_owned());
            Some("192.0.2.222".parse().unwrap())
        },
    );
    assert!(p.ok, "{:?}", p.failures);
    assert_eq!(queries, ["example.test"]);
    assert_eq!(p.nic_set, ["ens10np0", "ens2np0"]);
    assert_eq!(p.groups.len(), 2);
    assert_eq!(p.groups[1].nics, ["ens2np0"]);
    assert!(p.warnings.iter().any(|w| w.code == "nic_in_several_groups"));
    let p = plan(
        &inv,
        &names(&["auto"]),
        &names(&["192.0.2.222", "203.0.113.2"]),
        false,
        |_| None,
    );
    assert!(p.failures.iter().any(|f| f.code == "endpoint_unserved"));
}

#[test]
fn addresses_and_aliases_cannot_silently_duplicate_a_path() {
    let mut inv = inventory();
    inv.nics[2].addresses.push("192.0.2.99/24".parse().unwrap());
    for (list, code) in [
        (vec!["ens2np0"], "entry_ambiguous"),
        (vec!["192.0.2.99", "192.0.2.11"], "entry_duplicate"),
        (vec!["auto", "ens2np0"], "auto_mixed"),
        (vec!["::1"], "entry_ipv6"),
        (vec!["missing"], "entry_unresolved"),
    ] {
        let p = select(&inv, &list, false);
        assert!(
            !p.ok && p.failures.iter().any(|f| f.code == code),
            "{:?}",
            p.failures
        );
    }
    assert!(select(&inv, &["192.0.2.99"], false).ok);
    let p = plan(
        &inv,
        &names(&["ens10np0"]),
        &names(&["host", "host", "alias", "none"]),
        false,
        |s| (s != "none").then(|| "192.0.2.100".parse().unwrap()),
    );
    assert_eq!(p.endpoints.len(), 3);
    assert_eq!(
        p.failures.iter().map(|f| f.code).collect::<Vec<_>>(),
        ["endpoint_duplicate", "endpoint_no_ipv4"]
    );
    assert_eq!(p.warnings[0].code, "endpoint_same_address");
}

#[test]
fn deduplicates_ports_before_speed_selection_then_checks_neighbours() {
    let mut inv = inventory();
    inv.nics[7].port = inv.nics[2].port.clone();
    inv.nics[8].speed_mbps = None;
    inv.nics.reverse();
    let p = select(&inv, &["auto"], false);
    assert!(p.ok);
    assert_eq!(p.nic_set, ["ens2np0", "ens101np0"]);
    for code in [
        "shares_port",
        "slower_speed_tier",
        "speed_unknown_beside_known",
    ] {
        assert!(p.endpoints[0].reductions.iter().any(|r| r.code == code));
    }
    let p = select(&inv, &["ens10np0", "ens2np0"], false);
    assert!(
        p.failures
            .iter()
            .any(|f| f.code == "shared_port_common_endpoint")
    );
    inv.sysctls.arp_ignore = None;
    inv.sysctls.rp_filter = Some(1);
    inv.sysctls.arp_announce = Some(1);
    let p = select(&inv, &["ens2np0"], false);
    assert!(p.failures.iter().any(|f| f.code == "arp_flux"));
    assert!(p.failures.iter().any(|f| f.code == "rp_filter_strict"));
    assert!(p.warnings.iter().any(|w| w.code == "arp_announce_low"));
}

#[test]
fn rdma_requires_matching_gid_and_reports_unverified_dc() {
    let mut inv = inventory();
    let device = inv
        .rdma_devices
        .iter_mut()
        .find(|d| d.name == "mlx5_0")
        .unwrap();
    device.dc_supported = None;
    device.active_mtu = Some(2048);
    let p = select(&inv, &["ens2np0"], true);
    assert!(p.ok);
    assert_eq!(
        p.warnings.iter().map(|w| w.code).collect::<Vec<_>>(),
        ["roce_mtu_low", "rdma_dc_unknown"]
    );
    for g in &mut inv.nics[2].gids {
        g.port = 2;
    }
    let p = select(&inv, &["ens2np0"], true);
    assert_eq!(p.failures[0].code, "rocev2_gid_not_port_1");
    inv.nics[2].gids.clear();
    assert_eq!(
        select(&inv, &["ens2np0"], true).failures[0].code,
        "no_rocev2_gid"
    );
    assert!(select(&inv, &["ens2np0"], false).ok);
}

#[test]
fn prefix_edges_and_natural_order() {
    assert!(
        "0.0.0.0/0"
            .parse::<Prefix>()
            .unwrap()
            .contains("203.0.113.9".parse().unwrap())
    );
    assert!(
        !"192.0.2.1/32"
            .parse::<Prefix>()
            .unwrap()
            .contains("192.0.2.2".parse().unwrap())
    );
    assert!("192.0.2.1/33".parse::<Prefix>().is_err());
    assert!(natural("eth9p1", "eth10p0").is_lt());
    assert!(natural("eth9", "eth99999999999999999999999999").is_lt());
}
