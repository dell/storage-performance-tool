use super::*;
use spt_nic::pool::{Budget, Capacity, Group, Kind, Operation, Sizes, Step, Workload};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

const MIB: u64 = 1 << 20;
#[derive(Default)]
struct Fixture {
    registered: AtomicU64,
    released: AtomicU64,
    fail_at: u64,
    fail_release: bool,
}

impl Registrar for Fixture {
    fn register(&self, mapping: &Mapping, _size: usize) -> Result<NonNull<c_void>> {
        let n = self.registered.load(Relaxed) + 1;
        if n == self.fail_at {
            return Err("fixture registration failure");
        }
        self.registered.store(n, Relaxed);
        // The stand-in MR handle is the mapping address itself.
        Ok(mapping.address)
    }
    unsafe fn deregister(&self, pointer: NonNull<c_void>) -> bool {
        // SAFETY: deregister must run before unmap. Have the kernel check
        // the first page without dereferencing a possibly stale pointer.
        let mut state = 0;
        assert_eq!(unsafe { libc::mincore(pointer.as_ptr(), 1, &mut state) }, 0);
        self.released.fetch_add(1, Relaxed);
        !self.fail_release
    }
}

pub(crate) fn engine(bytes: u64, memlock: u64) -> Engine {
    let budget = Capacity {
        mem_total_bytes: 32 * MIB,
        cgroup_limit_bytes: None,
    }
    .budget(Some(bytes))
    .unwrap();
    Engine::new(budget, memlock, Pages::Transparent)
}

pub(crate) fn request() -> Request {
    let driver = || Workload {
        concurrency: 3,
        threshold_bytes: 1,
        multipart_objects: 0,
        multipart_parts: 0,
        operations: vec![Operation {
            kind: Kind::Create,
            part_bytes: 0,
            ranged: false,
            sizes: Sizes {
                range: Some([1, MIB]),
                ..Default::default()
            },
        }],
    };
    Request {
        steps: vec![Step {
            id: "work".into(),
            drivers: vec![driver(), driver()],
        }],
    }
}

fn policy(warn: bool) -> Policy {
    Policy {
        warn,
        prewarm: true,
    }
}

fn prepare(
    engine: &Engine,
    fixture: &Arc<Fixture>,
    warn: bool,
    stop: impl Fn() -> bool,
) -> Result<Prepared> {
    engine.prepare_with(
        &request(),
        0,
        &["a".into(), "b".into()],
        &[fixture.clone(), fixture.clone()],
        policy(warn),
        stop,
    )
}

#[test]
fn registration_failure_and_stop_roll_back_every_nic() {
    for fail_at in 1..=6 {
        let engine = engine(8 * MIB, 6 * MIB);
        let fixture = Arc::new(Fixture {
            fail_at,
            ..Default::default()
        });
        assert!(prepare(&engine, &fixture, false, || false).is_err());
        assert_eq!(fixture.registered.load(Relaxed), fail_at - 1);
        assert_eq!(fixture.released.load(Relaxed), fail_at - 1);
        assert_eq!(engine.mapped(), 0);
    }
    for after in 0..=6 {
        let engine = engine(8 * MIB, 6 * MIB);
        let fixture = Arc::new(Fixture::default());
        assert!(
            prepare(&engine, &fixture, false, || fixture
                .registered
                .load(Relaxed)
                >= after)
            .is_err()
        );
        assert_eq!(fixture.registered.load(Relaxed), after);
        assert_eq!(fixture.released.load(Relaxed), after);
        assert_eq!(engine.mapped(), 0);
    }
}

#[test]
fn live_lease_retains_registration_and_budget_across_pool_shutdown() {
    let engine = engine(8 * MIB, 8 * MIB);
    let fixture = Arc::new(Fixture::default());
    let mut step = prepare(&engine, &fixture, false, || false).unwrap();
    assert_eq!(engine.mapped(), 6 * MIB);
    let pool = &mut step.drivers[0][0];
    let lease = pool.take(18).unwrap().unwrap();
    // This size needs the other buffer's room, so it can only wait.
    assert!(pool.take(2 * MIB).unwrap().is_none());
    pool.recycle(lease).unwrap();
    let mut lease = pool.take(MIB).unwrap().unwrap();
    lease.fill(&[42; 64]).unwrap();
    assert!(lease.fill(&vec![0; MIB as usize + 1]).is_err());
    assert_eq!(fixture.registered.load(Relaxed), 6);
    drop(step);
    assert_eq!(fixture.released.load(Relaxed), 5);
    assert_eq!(engine.mapped(), MIB);
    lease.close().unwrap();
    assert_eq!(fixture.released.load(Relaxed), 6);
    assert_eq!(engine.mapped(), 0);
}

#[test]
fn an_invalidated_buffer_has_no_old_content_and_no_pattern() {
    let engine = engine(8 * MIB, 8 * MIB);
    let fixture = Arc::new(Fixture::default());
    let mut step = prepare(&engine, &fixture, false, || false).unwrap();
    let mut lease = step.drivers[0][0].take(MIB).unwrap().unwrap();
    for size in [0, 1, 7, 8, 9, 4097, MIB as usize - 3, MIB as usize] {
        lease.fill(&vec![42; MIB as usize]).unwrap();
        let mut fill = || {
            lease.invalidate(size);
            let (used, rest) = lease.contents().split_at(size);
            assert!(rest.iter().all(|&b| b == 42));
            used.to_vec()
        };
        // Whole words collide with a chance of 2^-64.
        let (first, second) = (fill(), fill());
        for (a, b) in first.as_chunks::<8>().0.iter().zip(second.as_chunks().0) {
            assert!(*a != [42; 8] && a != b);
        }
        // A peer may leave out the same byte of every page.
        for start in (0..size / 4096).filter(|_| size > 1 << 16).take(8) {
            let mut column = first.iter().skip(start).step_by(4096);
            let value = column.next().unwrap();
            assert!(!column.all(|other| other == value));
        }
    }
    lease.close().unwrap();
}

#[test]
fn memlock_is_mandatory_and_warn_never_lifts_either_limit() {
    let fixture = Arc::new(Fixture::default());
    assert!(prepare(&engine(8 * MIB, 6 * MIB - 1), &fixture, true, || false).is_err());
    let engine = engine(6 * MIB, 8 * MIB);
    assert!(prepare(&engine, &fixture, false, || false).is_err());
    assert_eq!(fixture.registered.load(Relaxed), 0);
    let mut step = prepare(&engine, &fixture, true, || false).unwrap();
    assert!(step.shortfall);
    assert!(engine.mapped() <= 6 * MIB);
    let lease = step.drivers[0][0].take(4).unwrap().unwrap();
    assert!(step.drivers[1][0].recycle(lease).is_err());
    drop(step);
    assert_eq!(engine.mapped(), 0);
}

#[test]
fn one_process_ceiling_survives_a_dropped_engine_handle() {
    let most = spt_nic::linux::capacity().unwrap().budget(None).unwrap();
    let most = most.bytes - most.reserve_bytes;
    let engine = Engine::open(Some(most), Pages::Transparent).unwrap();
    // Only what was not promised is left, or the limit for locked memory.
    let share = |engine: &Engine| engine.budget().budget_bytes.min(engine.memlock());
    let all = share(&engine);
    let pool = engine.pool(all - 4096);
    engine.settle();
    drop(engine);
    let left = Engine::open(Some(most), Pages::Transparent).unwrap();
    assert_eq!(share(&left), 4096);
    assert!(Engine::open(Some(4096), Pages::Transparent).is_err());
    drop((pool, left));
    let engine = Engine::open(Some(most), Pages::Transparent).unwrap();
    assert_eq!(share(&engine), all);
    drop(engine);
    // Drivers of a group divide it.
    let group = Group::new(3);
    let open = |group| Engine::open_in(group, Some(30 * MIB), Pages::Transparent);
    let all: Vec<_> = (0..4).map(|_| open(&group).unwrap()).collect();
    // The last one is a driver without buffers.
    assert!(all.iter().all(|e| e.budget().budget_bytes == 10 * MIB));
}

#[test]
fn concurrent_charge_is_page_rounded_until_unmap() {
    use std::sync::Barrier;
    let page = Pages::Transparent.size();
    let engine = engine(2 * page, u64::MAX);
    let barrier = Barrier::new(5);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let pool = engine.pool(page);
            let barrier = &barrier;
            scope.spawn(move || {
                let mapping = pool.map(1);
                barrier.wait();
                barrier.wait();
                drop(mapping);
            });
        }
        barrier.wait();
        assert_eq!(engine.mapped(), page * 2);
        barrier.wait();
    });
    assert_eq!(engine.mapped(), 0);
}

#[test]
#[ignore = "requires an unprovisioned 2 MiB hugetlb pool"]
fn unprovisioned_huge_pages_never_fall_back_and_restore_charges() {
    let base = std::path::Path::new("/sys/kernel/mm/hugepages/hugepages-2048kB");
    for name in ["nr_hugepages", "nr_overcommit_hugepages"] {
        assert_eq!(
            std::fs::read_to_string(base.join(name)).unwrap().trim(),
            "0"
        );
    }
    let budget = Capacity {
        mem_total_bytes: 32 * MIB,
        cgroup_limit_bytes: None,
    }
    .budget(Some(4 * MIB))
    .unwrap();
    let engine = Engine::new(budget, 4 * MIB, Pages::Huge2MiB);
    let pool = engine.pool(2 * MIB);
    for _ in 0..2 {
        let Err(reason) = pool.map(1) else {
            panic!("mapped unprovisioned huge pages")
        };
        assert!(reason.contains("mapping failed"));
        assert_eq!(engine.mapped(), 0);
    }
}

#[test]
fn dropping_a_concurrent_driver_refunds_only_its_own_mappings() {
    let engine = engine(8 * MIB, 16 * MIB);
    let fixture = Arc::new(Fixture::default());
    let mut step = prepare(&engine, &fixture, false, || false).unwrap();
    drop(step.drivers.pop());
    assert_eq!(engine.mapped(), 3 * MIB);
    // The first driver's registrations still count when preparing again.
    assert!(prepare(&engine, &fixture, false, || false).is_err());
    assert_eq!(engine.mapped(), 3 * MIB);
    drop(step);
    assert_eq!(engine.mapped(), 0);
}

#[test]
fn tight_budget_shares_pre_warm_across_concurrent_drivers() {
    let account = engine(4 * MIB, 8 * MIB);
    let fixture = Arc::new(Fixture::default());
    let mut step = prepare(&account, &fixture, true, || false).unwrap();
    assert!(step.shortfall);
    assert_eq!(account.mapped(), 4 * MIB);
    for driver in &mut step.drivers {
        for pool in driver {
            assert_eq!(pool.take(MIB).unwrap().unwrap().capacity(), MIB as usize);
        }
    }
}

#[test]
fn late_sizes_get_slack_without_displacing_known_demand() {
    let account = engine(6 * MIB, 8 * MIB);
    let fixture = Arc::new(Fixture::default());
    let mut plan = request();
    plan.steps[0].drivers[1].operations[0].sizes = Sizes {
        unknown: Some("late inventory".into()),
        ..Default::default()
    };
    let mut step = account
        .prepare_with(
            &plan,
            0,
            &["a".into(), "b".into()],
            &[fixture.clone(), fixture],
            policy(false),
            || false,
        )
        .unwrap();
    assert_eq!(account.mapped(), 3 * MIB);
    let _late = step.drivers[1][0].take(MIB).unwrap().unwrap();
    let _other = step.drivers[1][1].take(MIB).unwrap().unwrap();
}

#[test]
fn outstanding_mappings_reduce_admission_and_pre_warm_room() {
    let fixture = Arc::new(Fixture::default());
    let account = engine(8 * MIB, 8 * MIB);
    let _held = account.pool(3 * MIB).map(3 * MIB).unwrap();
    let mut plan = request();
    for driver in &mut plan.steps[0].drivers {
        driver.concurrency = 1;
        driver.operations[0].sizes.range = Some([1, 2 * MIB]);
    }
    let run = |warn| {
        account.prepare_with(
            &plan,
            0,
            &["a".into(), "b".into()],
            &[fixture.clone(), fixture.clone()],
            policy(warn),
            || false,
        )
    };
    assert_eq!(
        run(false).err(),
        Some("insufficient RLIMIT_MEMLOCK for RDMA buffers")
    );
    assert_eq!(
        run(true).err(),
        Some("insufficient RLIMIT_MEMLOCK for RDMA buffers")
    );
    let account = engine(8 * MIB, 12 * MIB);
    let _held = account.pool(3 * MIB).map(3 * MIB).unwrap();
    assert_eq!(
        prepare(&account, &fixture, false, || false).err(),
        Some("RDMA pool shortfall")
    );
    let step = prepare(&account, &fixture, true, || false).unwrap();
    assert!(step.shortfall);
    assert_eq!(account.mapped(), 7 * MIB);
}

#[test]
fn larger_size_class_can_replace_an_idle_registration() {
    let account = engine(2 * MIB, 2 * MIB);
    let fixture = Arc::new(Fixture::default());
    let mut plan = request();
    plan.steps[0].drivers.truncate(1);
    let driver = &mut plan.steps[0].drivers[0];
    driver.concurrency = 1;
    driver.operations[0].sizes.range = Some([1, 2 * MIB]);
    let domains: [Arc<dyn Registrar>; 1] = [fixture.clone()];
    let mut step = account
        .prepare_with(&plan, 0, &["a".into()], &domains, policy(false), || false)
        .unwrap();
    let pool = &mut step.drivers[0][0];
    let small = pool.take(1).unwrap().unwrap();
    assert_eq!(small.capacity(), MIB as usize);
    let active = pool.take(1).unwrap().unwrap();
    pool.recycle(small).unwrap();
    // It would fit once the active transfer ends. The next never can.
    assert!(pool.take(MIB + 1).unwrap().is_none());
    assert!(pool.take(4 * MIB).is_err());
    assert_eq!(fixture.released.load(Relaxed), 0);
    let reused = pool.take(1).unwrap().unwrap();
    assert_eq!(fixture.registered.load(Relaxed), 2);
    pool.recycle(reused).unwrap();
    drop(active);
    let large = pool.take(MIB + 1).unwrap().unwrap();
    assert_eq!(fixture.released.load(Relaxed), 2);
    assert_eq!(large.capacity(), 2 * MIB as usize);
    let counts = pool.counts();
    assert_eq!((counts.created, counts.hits, counts.evicted), (3, 1, 1));
    assert_eq!(counts.prewarmed, 0);
    assert_eq!(account.mapped(), 2 * MIB);
}

#[test]
fn rollback_reports_quarantine_before_registration_failure() {
    if !crate::tests::isolated() {
        return;
    }
    let account = engine(8 * MIB, 8 * MIB);
    let fixture = Arc::new(Fixture {
        fail_at: 3,
        fail_release: true,
        ..Default::default()
    });
    assert_eq!(
        prepare(&account, &fixture, false, || false).err(),
        Some("RDMA cleanup failed, restart worker")
    );
    assert_eq!(fixture.released.load(Relaxed), 2);
    assert_eq!(account.mapped(), 2 * MIB);
    assert_eq!(
        prepare(&account, &fixture, false, || false).err(),
        Some("RDMA cleanup failed, restart worker")
    );
}

// Quarantine lasts for the process lifetime. Exercise real production
// state in a fresh copy of this test executable, even under parallel tests.
pub(crate) fn isolated() -> bool {
    const FLAG: &str = "SPT_TEST_QUARANTINE";
    let thread = std::thread::current();
    let name = thread.name().unwrap();
    if std::env::var(FLAG).as_deref() == Ok(name) {
        return true;
    }
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .env(FLAG, name)
        .args(["--exact", name])
        .output()
        .unwrap();
    assert!(
        result.status.success() && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
        "{result:?}"
    );
    false
}

#[test]
fn warning_mode_assigns_whole_mappings_without_exceeding_the_budget() {
    // Each driver has two permits on the first NIC and one on the second.
    // Its share is the same on both, up to what the permits there need.
    let expected = [
        [[0, 0], [0, 0]],
        [[1, 1], [0, 0]],
        [[1, 1], [0, 0]],
        [[1, 1], [1, 1]],
        [[1, 1], [1, 1]],
        [[2, 1], [1, 1]],
        [[2, 1], [1, 1]],
        [[2, 1], [2, 1]],
    ];
    let fixture = Arc::new(Fixture::default());
    for (mib, expected) in (1..).zip(expected) {
        let account = engine(mib * MIB, 8 * MIB);
        let mut step = prepare(&account, &fixture, true, || false).unwrap();
        let mut leases = Vec::new();
        let mut taken = [[0; 2]; 2];
        for (driver, taken) in step.drivers.iter_mut().zip(&mut taken) {
            for (pool, taken) in driver.iter_mut().zip(taken) {
                while let Ok(Some(lease)) = pool.take(MIB) {
                    leases.push(lease);
                    *taken += 1;
                }
            }
        }
        assert_eq!(taken, expected, "{mib} MiB");
        assert_eq!(account.mapped(), leases.len() as u64 * MIB);
        assert!(account.mapped() <= mib * MIB);
        assert_eq!(step.shortfall, mib < 8);
        drop((leases, step));
        assert_eq!(account.mapped(), 0);
    }
}

#[test]
fn four_nic_warning_keeps_one_driver_usable() {
    let fixture = Arc::new(Fixture::default());
    let account = engine(7 * MIB, 8 * MIB);
    let mut plan = request();
    for driver in &mut plan.steps[0].drivers {
        driver.concurrency = 4;
    }
    let step = account
        .prepare_with(
            &plan,
            0,
            &["a".into(), "b".into(), "c".into(), "d".into()],
            &[fixture.clone(), fixture.clone(), fixture.clone(), fixture],
            policy(true),
            || false,
        )
        .unwrap();
    assert!(step.shortfall);
    assert_eq!(account.mapped(), 4 * MIB);
    assert_eq!(
        step.drivers
            .iter()
            .filter(|d| d.iter().all(|p| p.counts().prewarmed == 1))
            .count(),
        1
    );
}

#[test]
fn shares_use_page_charges_and_recover_an_unusable_remainder() {
    let names = ["a".into(), "b".into()];
    let mut plan = request();
    let known = |report: &spt_nic::pool::Demand, available, page| {
        let shares = shares(&report.steps[0], available, u64::MAX, 2, page).unwrap();
        assert!(shares.iter().all(|share| share.extra == 0));
        shares.iter().map(|share| share.known).collect::<Vec<_>>()
    };
    let report = plan.estimate(&names, 2 * MIB).unwrap();
    assert_eq!(known(&report, 7 * MIB, 2 * MIB), [2 * MIB, 0]);
    plan.steps[0].drivers[1].operations[0].sizes.range = Some([4 * MIB; 2]);
    let report = plan.estimate(&names, 4096).unwrap();
    // The second driver's smallest registration will not fit. The first
    // driver can still use a second registration on each NIC.
    assert_eq!(known(&report, 4 * MIB, 4096), [2 * MIB, 0]);
}

#[test]
fn unknown_demand_takes_what_known_demand_leaves() {
    let names = ["a", "b", "c", "d"].map(String::from);
    let mut plan = request();
    plan.steps[0].drivers[1].operations[0].sizes = Sizes {
        unknown: Some("late inventory".into()),
        ..Default::default()
    };
    let known = &mut plan.steps[0].drivers[0];
    known.concurrency = 5;
    known.operations[0].sizes.range = Some([2 * MIB; 2]);
    let extra = |plan: &Request, nics: usize, available, lockable| {
        let report = plan.estimate(&names[..nics], 4096).unwrap();
        shares(&report.steps[0], available, lockable, nics, 4096).unwrap()[1].extra
    };
    // Only the first NIC has two permits. The others leave 2 MiB each.
    assert_eq!(extra(&plan, 4, 16 * MIB, 16 * MIB), MIB);
    // The budget limits known demand to 8 of its 16 MiB of locked memory.
    let known = &mut plan.steps[0].drivers[0];
    known.concurrency = 4;
    known.operations[0].sizes.range = Some([4 * MIB; 2]);
    assert_eq!(extra(&plan, 2, 10 * MIB, 16 * MIB), MIB);
}

#[test]
fn a_driver_without_memory_comes_before_one_that_wants_more() {
    for reversed in [false, true] {
        let mut plan = request();
        let drivers = &mut plan.steps[0].drivers;
        let late = || Sizes {
            unknown: Some("late inventory".into()),
            ..Default::default()
        };
        drivers[0].concurrency = 1;
        drivers[0].operations[0].sizes.range = Some([MIB; 2]);
        let mut more = request().steps.remove(0).drivers.remove(0).operations;
        more[0].sizes = late();
        drivers[0].operations.append(&mut more);
        drivers[1].operations[0].sizes = late();
        if reversed {
            drivers.reverse();
        }
        let report = plan.estimate(&["a".to_owned()], 4096).unwrap();
        let granted = shares(&report.steps[0], 2 * MIB, 2 * MIB, 1, 4096).unwrap();
        assert!(granted.iter().all(|share| share.known + share.extra == MIB));
    }
}

#[test]
fn pool_limits_fit_the_process_ceiling_together() {
    let names = ["a".to_owned(), "b".into(), "c".into()];
    for unknown in [false, true] {
        for permits in 1..=8 {
            for largest in [MIB, 4 * MIB, 8 * MIB] {
                let mut plan = request();
                for driver in &mut plan.steps[0].drivers {
                    driver.concurrency = permits;
                    driver.operations[0].sizes.range = Some([1, largest]);
                }
                if unknown {
                    plan.steps[0].drivers[1].operations[0].sizes = Sizes {
                        unknown: Some("late inventory".into()),
                        ..Default::default()
                    };
                }
                let report = plan.estimate(&names, Pages::Transparent.size()).unwrap();
                let needed = report.peak_bytes;
                // More budget than locked memory, with and without slack.
                for memlock in [needed, needed + MIB, needed + 10 * MIB] {
                    let budget = Budget {
                        budget_bytes: 1 << 30,
                        ..engine(MIB, 0).budget()
                    };
                    let account = Engine::new(budget, memlock, Pages::Transparent);
                    let owner: Arc<dyn Registrar> = Arc::new(Fixture::default());
                    let owners = [owner.clone(), owner.clone(), owner];
                    let policy = Policy {
                        warn: false,
                        prewarm: false,
                    };
                    let step = account.prepare_with(&plan, 0, &names, &owners, policy, || false);
                    // Later sizes need at least one buffer on each NIC.
                    if unknown && memlock < needed + 3 * MIB {
                        assert!(step.is_err());
                        continue;
                    }
                    let limits = step.unwrap().drivers.into_iter().flatten();
                    let limits = limits.map(|p| p.pool.limit()).collect::<Vec<_>>();
                    assert!(!unknown || limits.iter().all(|limit| *limit > 0));
                    assert!(limits.iter().sum::<u64>() <= memlock, "{permits} {largest}");
                }
            }
        }
    }
}

#[test]
fn a_request_takes_the_smallest_idle_buffer_that_fits() {
    let account = engine(8 * MIB, 8 * MIB);
    let fixture: Arc<dyn Registrar> = Arc::new(Fixture::default());
    let mut pool = NicPool::new("a".into(), fixture, account.pool(7 * MIB));
    let leases = [4, 2, 1].map(|n| pool.take(n * MIB).unwrap().unwrap());
    for lease in leases {
        pool.recycle(lease).unwrap();
    }
    for mib in [1, 2, 4] {
        let lease = pool.take(1).unwrap().unwrap();
        assert_eq!(lease.capacity() as u64, mib * MIB);
        std::mem::forget(lease);
    }
}
