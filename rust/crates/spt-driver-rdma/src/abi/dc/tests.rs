//! Synthetic provider with deterministic failures at each transition.
use super::*;
use crate::{Engine, Pages};
use spt_nic::pool::Capacity;
use std::{
    cell::{Cell, RefCell},
    ffi::c_char,
};

thread_local! {
    static EVENTS: RefCell<String> = const { RefCell::new(String::new()) };
    static FAIL: Cell<char> = const { Cell::new(' ') };
    static CODE: Cell<c_int> = const { Cell::new(libc::EPERM) };
}

fn event(c: char) -> bool {
    EVENTS.with_borrow_mut(|s| s.push(c));
    if FAIL.get() != c {
        return false;
    }
    // Code zero is a failure that leaves errno alone.
    if CODE.get() != 0 {
        // SAFETY: errno belongs to this thread.
        unsafe { *libc::__errno_location() = CODE.get() };
    }
    true
}

/// A code that a successful call may leave behind.
fn stale() {
    // SAFETY: errno belongs to this thread.
    unsafe { *libc::__errno_location() = libc::EOPNOTSUPP };
}

fn marker() -> Ptr {
    NonNull::<u64>::dangling().as_ptr().cast()
}

unsafe extern "C" fn port(_: Ptr, number: u8, attr: *mut Port) -> c_int {
    if number != 1 || event('P') {
        return CODE.get();
    }
    // SAFETY: the caller passes a writable port attribute.
    let attr = unsafe { &mut *attr };
    attr.state = ACTIVE;
    attr.layer = ETHERNET;
    attr.mtu = 5;
    attr.lid = 7;
    0
}
unsafe extern "C" fn gid(
    _: Ptr,
    port: u32,
    index: u32,
    entry: *mut Entry,
    flags: u32,
    size: usize,
) -> c_int {
    if flags != 0 || size != 32 || event('G') {
        return CODE.get();
    }
    stale();
    // SAFETY: the caller supplies a writable Entry.
    unsafe {
        entry.write(Entry {
            port,
            index,
            interface: 42,
            kind: ROCE_V2,
            gid: plan().address.to_ipv6_mapped().octets(),
        });
    }
    0
}
unsafe extern "C" fn cq(_: Ptr, count: c_int, _: Ptr, _: Ptr, _: c_int) -> Ptr {
    if count != 128 || event('C') {
        null_mut()
    } else {
        marker()
    }
}
unsafe extern "C" fn srq(_: Ptr, attr: *mut Receive) -> Ptr {
    // SAFETY: test caller initialized the receive attributes.
    let attr = unsafe { &*attr };
    if attr.requests != 128 || attr.segments != 1 || event('S') {
        null_mut()
    } else {
        marker()
    }
}
unsafe extern "C" fn qp(_: Ptr, queue: *mut Queue, mlx: *mut Mlx) -> Ptr {
    // SAFETY: test caller initialized both attribute blocks.
    let (queue, mlx) = unsafe { (&*queue, &*mlx) };
    if queue.send != marker()
        || queue.receive != marker()
        || queue.shared != marker()
        || queue.kind != 255
        || queue.pd != marker()
        || queue.mask != 1
        || mlx.mask != 2
        || mlx.key != DC_KEY
        || mlx.kind != 1
        || event('Q')
    {
        return null_mut();
    }
    Box::into_raw(Box::new([0u32; 40])).cast()
}
unsafe extern "C" fn modify(qp: Ptr, attr: *mut Modify, mask: c_int) -> c_int {
    // SAFETY: the modify callback is synchronous and supplies both objects.
    let attr = unsafe { &*attr };
    match attr.state {
        INIT if attr.port == 1 && attr.access == 7 && mask == 57 && !event('I') => 0,
        RTR if attr.address.gid_index == 3
            && attr.mtu == 5
            && attr.address.port == 1
            && attr.address.global == 1
            && attr.address.hops == 64
            && attr.min_rnr == 12
            && mask == 33153
            && !event('R')
            && FAIL.get() != '!' =>
        {
            // SAFETY: qp points to our live 160-byte allocation.
            unsafe { qp.byte_add(52).cast::<u32>().write(0x1234) };
            0
        }
        _ => CODE.get(),
    }
}
unsafe extern "C" fn register(_: Ptr, _: Ptr, _: usize, _: c_int) -> Ptr {
    event('M');
    let mut mr = Box::new([0u32; 12]);
    mr[10] = 0x12345678;
    Box::into_raw(mr).cast()
}
unsafe extern "C" fn deregister(mr: Ptr) -> c_int {
    // SAFETY: only called once for the object returned by register.
    unsafe { drop(Box::from_raw(mr.cast::<[u32; 12]>())) };
    i32::from(event('m'))
}
unsafe extern "C" fn destroy_qp(qp: Ptr) -> c_int {
    // SAFETY: only called once for the object returned by qp.
    unsafe { drop(Box::from_raw(qp.cast::<[u32; 40]>())) };
    i32::from(event('q') || FAIL.get() == '!')
}
unsafe extern "C" fn destroy_srq(_: Ptr) -> c_int {
    event('s');
    0
}
unsafe extern "C" fn destroy_cq(_: Ptr) -> c_int {
    event('c');
    0
}
unsafe extern "C" fn release(_: Ptr) -> c_int {
    i32::from(event('p'))
}
unsafe extern "C" fn close(_: Ptr) -> c_int {
    event('d');
    0
}

// The fixture supplies its own open domain, so no device list is needed.
unsafe extern "C" fn list(_: *mut c_int) -> *mut Ptr {
    null_mut()
}
unsafe extern "C" fn free_list(_: *mut Ptr) {}
unsafe extern "C" fn name(_: Ptr) -> *const c_char {
    c"fixture".as_ptr()
}
unsafe extern "C" fn create(_: Ptr) -> Ptr {
    marker()
}
unsafe extern "C" fn supported(_: Ptr) -> bool {
    true
}

fn plan() -> Gid {
    Gid {
        device: "fixture".into(),
        port: 1,
        index: 3,
        address: [192, 0, 2, 7].into(),
        roce_v2: true,
    }
}

fn domain() -> Arc<Domain> {
    let runtime = Arc::new(Runtime {
        api: Api {
            supported,
            query_port: port,
            query_gid: gid,
            create_cq: cq,
            create_srq: srq,
            create_qp: qp,
            modify,
            destroy_qp,
            destroy_cq,
            destroy_srq,
        },
        list,
        free_list,
        name,
        open: create,
        allocate: create,
        release,
        close,
        register,
        deregister,
        _libraries: std::array::from_fn(|_| Library::open(c"libc.so.6").unwrap()),
    });
    Arc::new(Domain {
        runtime,
        context: NonNull::new(marker()).unwrap(),
        pd: NonNull::new(marker()).unwrap(),
    })
}

#[test]
fn each_failed_transition_releases_only_live_dependencies_in_reverse() {
    for (fail, expected) in [
        ('P', "Ppd"),
        ('G', "PGpd"),
        ('C', "PGCpd"),
        ('S', "PGCScpd"),
        ('Q', "PGCSQscpd"),
        ('I', "PGCSQIqscpd"),
        ('R', "PGCSQIRqscpd"),
    ] {
        FAIL.set(fail);
        // Only a device that cannot do this may be replaced by HTTP.
        for (code, denied) in [
            (libc::EPERM, true),
            (libc::ENOMEM, true),
            (libc::EINVAL, true),
            // The provider gave no reason, after a successful GID query
            // had left one behind.
            (0, true),
            (libc::ENODATA, fail != 'G'),
            (libc::EOPNOTSUPP, false),
        ] {
            // A returned code of zero is a success.
            if code == 0 && !matches!(fail, 'C' | 'S' | 'Q') {
                continue;
            }
            CODE.set(code);
            let refusal = Target::create(domain(), &plan(), 42).err().unwrap();
            assert_eq!(
                matches!(refusal, Refusal::Denied(_)),
                denied,
                "{fail} {code}"
            );
            assert_eq!(EVENTS.take(), expected);
        }
    }
}

#[test]
fn changed_address_interface_or_gid_never_allocates_a_queue() {
    for (gid, interface) in [
        (
            Gid {
                address: [192, 0, 2, 8].into(),
                ..plan()
            },
            42,
        ),
        (plan(), 43),
        (
            Gid {
                index: 256,
                ..plan()
            },
            42,
        ),
        (
            Gid {
                roce_v2: false,
                ..plan()
            },
            42,
        ),
        (Gid { port: 2, ..plan() }, 42),
    ] {
        assert!(Target::create(domain(), &gid, interface).is_err());
        assert!(!EVENTS.take().contains('C'));
    }
}

#[test]
fn offer_owns_registration_and_target_until_completion_or_abandonment() {
    let budget = Capacity {
        mem_total_bytes: 8 << 20,
        cgroup_limit_bytes: None,
    }
    .budget(None)
    .unwrap();
    let engine = Engine::new(budget, u64::MAX, Pages::Transparent);
    for confirm in [false, true] {
        let target = Arc::new(Target::create(domain(), &plan(), 42).unwrap());
        assert_eq!(target.active_mtu(), 4096);
        let lease = RdmaLease::register(&engine.pool(1 << 20), target.domain(), 1 << 20).unwrap();
        let address = lease.0.as_ref().unwrap().mapping.address.as_ptr() as usize;
        let transfer = target.put(lease, &[42; 64]).unwrap();
        assert_eq!(
            transfer.token.as_str(),
            format!(
                "{address:016x}:00000040:12345678:0007:001234:1:00000000000000000000ffffc0000207"
            )
        );
        drop(target);
        assert_eq!(EVENTS.take(), "PGCSQIRM");
        if confirm {
            // SAFETY: this provider does not perform a DMA operation.
            let lease = unsafe { Completed(transfer).confirmed() };
            assert_eq!(EVENTS.take(), "qsc");
            assert_eq!(engine.mapped(), 1 << 20);
            lease.close().unwrap();
            assert_eq!(EVENTS.take(), "mpd");
        } else {
            drop(transfer);
            assert_eq!(EVENTS.take(), "mqscpd");
        }
        assert_eq!(engine.mapped(), 0);
    }
}

#[tokio::test]
async fn registration_survives_until_final_http_receipt_or_cancellation() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::time::{Duration, timeout};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = Client::from_config(&serde_json::json!({"storage":{
        "net":{"node":{"addrs":["127.0.0.1"],"port":listener.local_addr().unwrap().port()}},
        "auth":{"version":4,"uid":"example","secret":"sample"}
    }}))
    .unwrap();
    let budget = Capacity {
        mem_total_bytes: 8 << 20,
        cgroup_limit_bytes: None,
    }
    .budget(None)
    .unwrap();
    let engine = Engine::new(budget, u64::MAX, Pages::Transparent);
    for cancel in [false, true] {
        client.connect().await.unwrap();
        let mut peer = BufReader::new(listener.accept().await.unwrap().0);
        let target = Arc::new(Target::create(domain(), &plan(), 42).unwrap());
        let lease = RdmaLease::register(&engine.pool(1 << 20), target.domain(), 1 << 20).unwrap();
        let transfer = target.get(lease, 64).unwrap();
        drop(target);
        assert_eq!(EVENTS.take(), "PGCSQIRM");
        let mut ignored = ();
        let mut request = Box::pin(transfer.send(
            &mut client,
            Object::plain("/bucket/key"),
            Policy::default(),
            &mut ignored,
        ));
        timeout(Duration::from_secs(3), async {
            tokio::select! {
                _ = &mut request => panic!("request ended without a reply"),
                _ = async {
                    let mut head = String::new();
                    while !head.ends_with("\r\n\r\n") {
                        assert_ne!(peer.read_line(&mut head).await.unwrap(), 0);
                    }
                    assert!(head.contains(":00000040:12345678:0007:001234:"));
                } => {}
            }
            assert!(EVENTS.take().is_empty());
            assert_eq!(engine.mapped(), 1 << 20);
            if cancel {
                drop(request);
            } else {
                peer.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nx-amz-rdma-reply: 200\r\nx-amz-rdma-bytes-transferred: 64\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n").await.unwrap();
                let (receipt, transfer) = request.await.unwrap();
                assert_eq!(receipt, Receipt::Transferred {bytes:64, assumed:false});
                assert!(EVENTS.take().is_empty());
                transfer.close().unwrap();
            }
            // The S3 socket may use zero linger.
            match peer.read(&mut [0]).await {
                Ok(0) => {}
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
                _ => panic!("socket remained open or sent unexpected data"),
            }
        }).await.unwrap();
        assert_eq!(engine.mapped(), 0);
        assert_eq!(EVENTS.take(), "mqscpd");
    }
}

#[test]
fn failed_queue_rollback_fences_sibling_registrations() {
    if !crate::tests::isolated() {
        return;
    }
    let sibling = domain();
    let engine = crate::tests::engine(4 << 20, 4 << 20);
    let pool = engine.pool(2 << 20);
    FAIL.set('!');
    let failure = Target::create(domain(), &plan(), 42);
    assert_eq!(failure.err(), Some(crate::QUARANTINED.into()));
    assert_eq!(
        RdmaLease::register(&pool, sibling, 64).err(),
        Some(crate::QUARANTINED)
    );
}

#[test]
fn failed_deregistration_blocks_an_existing_target() {
    if !crate::tests::isolated() {
        return;
    }
    let engine = crate::tests::engine(4 << 20, 4 << 20);
    let target = Arc::new(Target::create(domain(), &plan(), 42).unwrap());
    let pool = engine.pool(2 << 20);
    let a = RdmaLease::register(&pool, target.domain(), 64).unwrap();
    let b = RdmaLease::register(&pool, target.domain(), 64).unwrap();
    FAIL.set('m');
    assert_eq!(target.get(a, 65).err(), Some(crate::QUARANTINED));
    FAIL.set(' ');
    assert_eq!(target.get(b, 64).err(), Some(crate::QUARANTINED));
    assert_eq!(
        target.domain.runtime.domain("fixture").err(),
        Some(crate::QUARANTINED.into())
    );
}

#[test]
fn pool_close_reports_final_domain_failure() {
    if !crate::tests::isolated() {
        return;
    }
    let engine = crate::tests::engine(4 << 20, 4 << 20);
    let pool = crate::NicPool::new("fixture".into(), domain(), engine.pool(1 << 20));
    FAIL.set('p');
    assert_eq!(pool.close(), Err(crate::QUARANTINED));
    assert_eq!(EVENTS.take(), "p");
}

#[test]
fn busy_domain_does_not_mask_target_teardown_failure() {
    if !crate::tests::isolated() {
        return;
    }
    let owner = domain();
    let target = Arc::new(Target::create(owner.clone(), &plan(), 42).unwrap());
    FAIL.set('q');
    assert_eq!(target.close(), Err(crate::QUARANTINED));
    assert_eq!(EVENTS.take(), "PGCSQIRq");
}

#[test]
fn rejection_reports_foreign_lease_cleanup_failure() {
    if !crate::tests::isolated() {
        return;
    }
    let engine = crate::tests::engine(4 << 20, 4 << 20);
    let mut pool = crate::NicPool::new("fixture".into(), domain(), engine.pool(1 << 20));
    let lease = RdmaLease::register(&pool.pool, domain(), 64).unwrap();
    FAIL.set('m');
    assert_eq!(pool.recycle(lease), Err(crate::QUARANTINED));
}

mod admission;
