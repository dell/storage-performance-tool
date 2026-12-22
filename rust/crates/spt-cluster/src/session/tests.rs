use super::*;
use std::{
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, DuplexStream, duplex},
    net::TcpStream,
    task::JoinHandle,
    time::sleep,
};
use tonic::Code;
use wire::{Command, OpenRequest};

const LONG: Duration = Duration::from_secs(10);

fn build() -> EngineBuildInfo {
    EngineBuildInfo {
        schema_version: 2,
        product: "spt-engine".into(),
        version: "6.0.0-alpha.0".into(),
        revision: "a".repeat(40),
        build_time: "2026-12-20T00:00:00Z".into(),
        development: true,
        source_dirty: Some(false),
        target: "x86_64-unknown-linux-gnu".into(),
        features: vec!["s3".into()],
    }
}

fn open() -> OpenRequest {
    OpenRequest {
        protocol: PROTOCOL,
        entry_build_json: encode(&build()).unwrap(),
    }
}

async fn bind(lease: Duration) -> (DuplexStream, LaunchKey, Worker<DuplexStream>, Contact) {
    let (mut pipe, reader) = duplex(64);
    let key = LaunchKey::send(&mut pipe).await.unwrap();
    let (worker, contact) = Worker::bind(reader, build(), lease).await.unwrap();
    (pipe, key, worker, contact)
}

#[derive(Default)]
struct Probe {
    started: AtomicBool,
    stopped: AtomicBool,
}

type Exit = JoinHandle<Result<Stop, &'static str>>;

fn launch(worker: Worker<DuplexStream>) -> (Arc<Probe>, Exit) {
    let probe = Arc::new(Probe::default());
    let task = probe.clone();
    let exit = tokio::spawn(
        worker.serve(Duration::from_secs(1), move |flag| async move {
            assert!(!task.started.swap(true, Ordering::SeqCst));
            while !flag.load(Ordering::Acquire) {
                sleep(Duration::from_millis(1)).await;
            }
            task.stopped.store(true, Ordering::Release);
        }),
    );
    (probe, exit)
}

async fn stopped(probe: &Probe, exit: Exit, expected: Stop) {
    let outcome = timeout(Duration::from_secs(3), exit)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome, Ok(expected));
    assert!(probe.started.load(Ordering::Acquire));
    assert!(probe.stopped.load(Ordering::Acquire));
}

#[tokio::test]
async fn repeated_authenticated_sessions_stop_and_release_the_listener() {
    for _ in 0..5 {
        let (_pipe, key, worker, contact) = bind(LONG).await;
        let (probe, exit) = launch(worker);
        let mut controller = Controller::open(&contact, key, &build()).await.unwrap();
        assert_eq!(controller.lease(), LONG);
        assert_eq!(controller.build(), &build());
        controller.heartbeat().await.unwrap();
        controller.heartbeat().await.unwrap();
        controller.cancel().await.unwrap();
        stopped(&probe, exit, Stop::Cancelled).await;
        assert!(
            TcpStream::connect((Ipv4Addr::LOCALHOST, contact.port))
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn every_route_requires_one_launch_credential() {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let mut raw = client::connect(&contact).await.unwrap();
    let wrong = LaunchKey::from_bytes(&[0xab; 32]);
    let mut duplicate = key.authorize(open());
    duplicate.metadata_mut().append(AUTH, wrong.0.clone());
    assert!(key.0.is_sensitive());
    for request in [
        tonic::Request::new(open()),
        wrong.authorize(open()),
        duplicate,
    ] {
        let error = raw.open(request).await.unwrap_err();
        assert_eq!(error.code(), Code::Unauthenticated);
        assert!(!format!("{error:?}").contains(&hex::encode([0xab; 32])));
    }
    assert!(!probe.started.load(Ordering::Acquire));
    let mut controller = Controller::open(&contact, key, &build()).await.unwrap();
    let cmd = Command { sequence: 1 };
    for request in [tonic::Request::new(cmd), wrong.authorize(cmd)] {
        assert_eq!(
            raw.heartbeat(request).await.unwrap_err().code(),
            Code::Unauthenticated
        );
    }
    for request in [tonic::Request::new(cmd), wrong.authorize(cmd)] {
        assert_eq!(
            raw.cancel(request).await.unwrap_err().code(),
            Code::Unauthenticated
        );
    }
    controller.heartbeat().await.unwrap();
    controller.cancel().await.unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
}

#[tokio::test]
async fn neither_certificate_nor_key_can_be_reused_across_launches() {
    let (old_pipe, old_key, old_worker, mut old_contact) = bind(LONG).await;
    let (_, old_exit) = launch(old_worker);
    drop(old_pipe);
    assert_eq!(old_exit.await.unwrap(), Ok(Stop::PipeClosed));
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    old_contact.port = contact.port;
    assert!(client::connect(&old_contact).await.is_err());
    assert!(Controller::open(&contact, old_key, &build()).await.is_err());
    assert!(!probe.started.load(Ordering::Acquire));
    Controller::open(&contact, key, &build())
        .await
        .unwrap()
        .cancel()
        .await
        .unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
}

#[tokio::test]
async fn admission_checks_protocol_and_complete_native_identity_before_start() {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let mut raw = client::connect(&contact).await.unwrap();
    let mut incomplete = build();
    incomplete.source_dirty = None;
    let mut invalid = build();
    invalid.revision = "short".into();
    let mut other = build();
    other.features.clear();
    let mut unknown = build();
    unknown.schema_version = 99;
    let mut requests = vec![
        OpenRequest {
            protocol: 99,
            ..open()
        },
        OpenRequest {
            entry_build_json: b"{}".to_vec(),
            ..open()
        },
    ];
    for record in [incomplete, invalid, other, unknown, build().legacy_record()] {
        requests.push(OpenRequest {
            entry_build_json: serde_json::to_vec(&record).unwrap(),
            ..open()
        });
    }
    for request in requests {
        assert!(check_peer(&build(), request.protocol, &request.entry_build_json).is_err());
        assert_eq!(
            raw.open(key.authorize(request)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
    }
    assert!(!probe.started.load(Ordering::Acquire));
    Controller::open(&contact, key, &build())
        .await
        .unwrap()
        .cancel()
        .await
        .unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
}

#[tokio::test]
async fn commands_are_strictly_ordered_across_connections_and_routes() {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let mut raw = client::connect(&contact).await.unwrap();
    let mut second = client::connect(&contact).await.unwrap();
    let command = |sequence| key.authorize(Command { sequence });
    assert_eq!(
        raw.heartbeat(command(1)).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    raw.open(key.authorize(open())).await.unwrap();
    assert_eq!(
        second.open(key.authorize(open())).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    second.heartbeat(command(1)).await.unwrap();
    for n in [0, 1, 3, u64::MAX] {
        assert_eq!(
            raw.heartbeat(command(n)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        assert_eq!(
            raw.cancel(command(n)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
    }
    raw.cancel(command(2)).await.unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
}

#[tokio::test]
async fn only_fresh_heartbeats_extend_the_lease() {
    let (_pipe, key, worker, contact) = bind(Duration::from_millis(800)).await;
    let (probe, exit) = launch(worker);
    let mut raw = client::connect(&contact).await.unwrap();
    raw.open(key.authorize(open())).await.unwrap();
    for sequence in 1..=3 {
        sleep(Duration::from_millis(330)).await;
        raw.heartbeat(key.authorize(Command { sequence }))
            .await
            .unwrap();
    }
    let invalid = tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(80)).await;
            let error = raw
                .heartbeat(key.authorize(Command { sequence: 3 }))
                .await
                .unwrap_err();
            if error.code() != Code::FailedPrecondition {
                break;
            }
        }
    });
    stopped(&probe, exit, Stop::LeaseExpired).await;
    timeout(RPC_TIMEOUT, invalid).await.unwrap().unwrap();
    assert!(client::connect(&contact).await.is_err());
}

#[tokio::test]
async fn lost_pipe_fences_active_session_even_with_stalled_tls_clients() {
    let (pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let mut controller = Controller::open(&contact, key, &build()).await.unwrap();
    let mut stalled = TcpStream::connect((Ipv4Addr::LOCALHOST, contact.port))
        .await
        .unwrap();
    stalled.write_all(&[22, 3]).await.unwrap();
    controller.heartbeat().await.unwrap();
    drop(pipe);
    stopped(&probe, exit, Stop::PipeClosed).await;
    assert!(controller.heartbeat().await.is_err());
    assert!(matches!(
        timeout(RPC_TIMEOUT, stalled.read_u8()).await,
        Ok(Err(_))
    ));
}

#[tokio::test]
async fn missing_or_malformed_launch_and_stalled_open_do_not_start_work() {
    for input in [&[1; 3][..], &[0; 32][..]] {
        assert!(Worker::bind(input, build(), LONG).await.is_err());
    }
    for lease in [
        Duration::ZERO,
        Duration::MAX,
        Duration::from_micros(100_001),
    ] {
        assert!(Worker::bind(&[1; 32][..], build(), lease).await.is_err());
    }
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let _stalled = TcpStream::connect((Ipv4Addr::LOCALHOST, contact.port))
        .await
        .unwrap();
    assert_eq!(
        timeout(RPC_TIMEOUT + Duration::from_secs(2), exit)
            .await
            .unwrap()
            .unwrap(),
        Ok(Stop::OpenTimeout)
    );
    assert!(!probe.started.load(Ordering::Acquire));
    assert!(Controller::open(&contact, key, &build()).await.is_err());
}

#[tokio::test]
async fn uncooperative_callback_is_a_drain_error_even_after_cancel_ack() {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let exit = tokio::spawn(worker.serve(Duration::from_millis(50), |_| std::future::pending()));
    Controller::open(&contact, key, &build())
        .await
        .unwrap()
        .cancel()
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), exit)
            .await
            .unwrap()
            .unwrap(),
        Err("worker drain timed out")
    );
}

#[tokio::test]
async fn stalled_http2_preface_does_not_hold_the_worker_open() {
    use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};
    use tokio_rustls::TlsConnector;

    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let controller = Controller::open(&contact, key, &build()).await.unwrap();
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(contact.certificate_der))
        .unwrap();
    let mut config =
        ClientConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec()];
    let tcp = TcpStream::connect((Ipv4Addr::LOCALHOST, contact.port))
        .await
        .unwrap();
    let mut stalled = TlsConnector::from(Arc::new(config))
        .connect("localhost".try_into().unwrap(), tcp)
        .await
        .unwrap();
    assert_eq!(stalled.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
    controller.cancel().await.unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
    // An abrupt close may give UnexpectedEof instead of a TLS close_notify.
    let mut data = Vec::new();
    let _ = timeout(Duration::from_secs(1), stalled.read_to_end(&mut data))
        .await
        .unwrap();
}

#[tokio::test]
async fn lost_control_connection_expires_even_with_an_open_launch_pipe() {
    let (_pipe, key, worker, contact) = bind(Duration::from_millis(350)).await;
    let (probe, exit) = launch(worker);
    let mut raw = client::connect(&contact).await.unwrap();
    raw.open(key.authorize(open())).await.unwrap();
    drop(raw);
    stopped(&probe, exit, Stop::LeaseExpired).await;
}

#[tokio::test]
async fn over_limit_message_is_rejected_before_start() {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let mut raw = client::connect(&contact)
        .await
        .unwrap()
        .max_encoding_message_size(2 * MESSAGE_LIMIT);
    let mut request = open();
    request.entry_build_json.resize(MESSAGE_LIMIT + 1, b' ');
    assert_eq!(
        raw.open(key.authorize(request)).await.unwrap_err().code(),
        Code::OutOfRange
    );
    assert!(!probe.started.load(Ordering::Acquire));
    Controller::open(&contact, key, &build())
        .await
        .unwrap()
        .cancel()
        .await
        .unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
}

async fn check_admission_with_idle_peers<T>(connect: impl AsyncFn(&Contact) -> T) {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    // Fill every slot with the same kind of peer so each deadline is tested independently.
    let mut peers = Vec::with_capacity(server::MAX_CONNECTIONS);
    for _ in 0..server::MAX_CONNECTIONS {
        peers.push(connect(&contact).await);
    }
    let controller = timeout(
        Duration::from_secs(4),
        Controller::open(&contact, key, &build()),
    )
    .await
    .expect("idle connections prevented admission")
    .unwrap();
    drop(peers);
    controller.cancel().await.unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
}

#[tokio::test]
async fn idle_tcp_connections_cannot_consume_the_entire_open_deadline() {
    check_admission_with_idle_peers(async |contact| {
        TcpStream::connect((Ipv4Addr::LOCALHOST, contact.port))
            .await
            .unwrap()
    })
    .await;
}

#[tokio::test]
async fn idle_tls_connections_cannot_consume_the_entire_open_deadline() {
    check_admission_with_idle_peers(async |contact| client::connect(contact).await.unwrap()).await;
}

#[tokio::test]
async fn interrupted_pipe_read_does_not_stop_the_worker() {
    use std::{
        io,
        pin::Pin,
        task::{Context, Poll},
    };
    use tokio::io::{AsyncRead, ReadBuf};
    struct InterruptOnce(Option<[u8; 32]>, bool);
    impl AsyncRead for InterruptOnce {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            out: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if let Some(key) = self.0.take() {
                out.put_slice(&key);
                return Poll::Ready(Ok(()));
            }
            if !self.1 {
                self.1 = true;
                return Poll::Ready(Err(io::ErrorKind::Interrupted.into()));
            }
            Poll::Pending
        }
    }
    let key = LaunchKey::from_bytes(&[42; 32]);
    let (worker, contact) = Worker::bind(InterruptOnce(Some([42; 32]), false), build(), LONG)
        .await
        .unwrap();
    let exit = tokio::spawn(worker.serve(Duration::from_secs(1), |stop| async move {
        while !stop.load(Ordering::Acquire) {
            sleep(Duration::from_millis(1)).await;
        }
    }));
    let mut controller = Controller::open(&contact, key, &build()).await.unwrap();
    controller.heartbeat().await.unwrap();
    controller.cancel().await.unwrap();
    assert_eq!(exit.await.unwrap(), Ok(Stop::Cancelled));
}

#[tokio::test]
async fn forwarded_session_uses_only_the_supplied_stream_and_launch_certificate() {
    let (old_pipe, _, old_worker, old_contact) = bind(LONG).await;
    let (_, old_exit) = launch(old_worker);
    drop(old_pipe);
    assert_eq!(old_exit.await.unwrap(), Ok(Stop::PipeClosed));

    let (_pipe, key, worker, mut contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let address = (Ipv4Addr::LOCALHOST, contact.port);
    let impostor = Contact {
        port: contact.port,
        certificate_der: old_contact.certificate_der,
    };
    let invalid = LaunchKey(key.0.clone());
    let stream = TcpStream::connect(address).await.unwrap();
    assert!(
        Controller::open_over(&impostor, invalid, &build(), stream)
            .await
            .is_err()
    );
    assert!(!probe.started.load(Ordering::Acquire));

    let stream = TcpStream::connect(address).await.unwrap();
    // A direct TCP fallback to this port would fail.
    contact.port = 0;
    let mut control = Controller::open_over(&contact, key, &build(), stream)
        .await
        .unwrap();
    control.heartbeat().await.unwrap();
    control.cancel().await.unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
}

#[tokio::test]
async fn losing_the_forward_after_admission_closes_the_session_without_direct_fallback() {
    let (pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let address = (Ipv4Addr::LOCALHOST, contact.port);
    let mut socket = TcpStream::connect(address).await.unwrap();
    let (stream, mut forward) = duplex(8192);
    let mut control = tokio::select! {
        result = async {
            let mut control = Controller::open_over(&contact, key, &build(), stream).await.unwrap();
            control.heartbeat().await.unwrap();
            control
        } => result,
        _ = tokio::io::copy_bidirectional(&mut forward, &mut socket) => panic!("forward ended during admission"),
    };

    // Stop the forward, then wait for HTTP/2 to drop its end of the stream.
    // An immediate heartbeat could fail on the old socket even if the
    // connector would subsequently reconnect over direct TCP.
    drop(socket);
    timeout(Duration::from_secs(3), async {
        tokio::io::AsyncWriteExt::shutdown(&mut forward)
            .await
            .unwrap();
        tokio::io::copy(&mut forward, &mut tokio::io::sink())
            .await
            .unwrap();
    })
    .await
    .expect("client did not close the broken forward");
    assert!(control.heartbeat().await.is_err());
    assert_eq!(control.heartbeat().await, Err("worker session closed"));
    drop(TcpStream::connect(address).await.unwrap());
    drop(pipe);
    stopped(&probe, exit, Stop::PipeClosed).await;
}

mod steps;
