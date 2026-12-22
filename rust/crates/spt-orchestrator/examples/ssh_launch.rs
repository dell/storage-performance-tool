//! Opt-in Linux canary. This executable acts as both controller and worker.
//! Only disposable host keys and a loopback sshd are used.
#[cfg(not(target_os = "linux"))]
fn main() {
    panic!("requires Linux");
}

#[cfg(target_os = "linux")]
#[path = "../tests/support/sshd.rs"]
mod sshd;

#[cfg(target_os = "linux")]
#[tokio::main(flavor = "current_thread")]
async fn main() {
    use std::env;
    let args: Vec<_> = env::args().skip(1).collect();
    if args == ["--local-fixture"] {
        canary::local().await;
    } else if args == ["version", "--json"] {
        println!("{}", serde_json::json!(canary::build()));
    } else if args == ["node", "--worker-session"] {
        canary::worker().await;
    } else if args == ["node", "--worker-session", "--cgroup-slice=bench-io.slice"] {
        // Observe the exact argv without requesting real placement from sshd.
        let home = std::path::PathBuf::from(env::var_os("HOME").unwrap());
        std::fs::File::create_new(home.join("events/slice-received")).unwrap();
        canary::worker().await;
    } else {
        assert!(args.is_empty());
        canary::controller().await;
    }
}

#[cfg(target_os = "linux")]
mod canary {
    use super::sshd;
    use spt_build_info::EngineBuildInfo;
    use spt_cluster::fleet::{Fleet, Member};
    use spt_orchestrator::{Payload, Platform, RemoteWorker, SshHost, WorkerImage, serve_session};
    use std::{
        fs, io::Write, os::unix::fs::PermissionsExt, path::Path, sync::atomic::Ordering,
        time::Duration,
    };
    use tokio::time::{sleep, timeout};

    const LEASE: Duration = Duration::from_secs(3);
    const WAIT: Duration = Duration::from_secs(10);

    pub fn build() -> EngineBuildInfo {
        EngineBuildInfo::current(vec!["fixture".into()])
    }

    pub async fn worker() {
        // The local route clears HOME. Its private executable copy lives
        // next to the event directory. SSH uses the fixture account's HOME.
        let exe = std::env::current_exe().unwrap();
        let home = if exe.ends_with("spt-local-fixture") {
            assert!(std::env::var_os("HOME").is_none());
            exe.parent().unwrap().to_owned()
        } else {
            std::path::PathBuf::from(std::env::var_os("HOME").unwrap())
        };
        let dir = home.join("events");
        let pid = std::process::id();
        let record = |name: &str| {
            fs::File::create_new(dir.join(format!("{pid}-{name}"))).unwrap();
        };
        record("start");
        let result = serve_session(
            build(),
            LEASE,
            WAIT,
            std::future::pending(),
            move |cancel, steps| async move {
                // Neither accidental output nor an exec'd helper may reach the
                // launch channel. Check both the standard and private descriptors.
                println!("fixture worker output");
                eprintln!("fixture worker diagnostic");
                assert!(
                    tokio::process::Command::new("/bin/sh")
                        .kill_on_drop(true)
                        .args([
                            "-c",
                            r#"
                        for fd in 0 1 2; do
                            test "/proc/self/fd/$fd" -ef /dev/null || exit 1
                        done
                        for fd in /proc/self/fd/*; do
                            if test -p "$fd"; then exit 1; fi
                        done
                    "#
                        ])
                        .status()
                        .await
                        .unwrap()
                        .success()
                );
                assert_eq!(std::env::current_dir().unwrap(), Path::new("/"));
                while !cancel.load(Ordering::Acquire) {
                    sleep(Duration::from_millis(5)).await;
                }
                drop(steps);
            },
        )
        .await;
        match result {
            Ok(stop) => {
                record(&format!("{stop:?}"));
                if dir.join("fail-exit").exists() {
                    std::process::exit(1);
                }
            }
            Err(_) => {
                record("refused");
                std::process::exit(1);
            }
        }
    }

    async fn exited(dir: &Path, reason: &str) {
        timeout(WAIT, async {
            loop {
                let pids = fs::read_dir(dir)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                    .filter_map(|s| s.strip_suffix("-start").map(str::to_owned))
                    .collect::<Vec<_>>();
                assert!(pids.len() <= 2);
                for pid in pids {
                    let end = dir.join(format!("{pid}-{reason}"));
                    if end.exists() && !Path::new(&format!("/proc/{pid}/exe")).exists() {
                        fs::remove_file(dir.join(format!("{pid}-start"))).unwrap();
                        fs::remove_file(end).unwrap();
                        return;
                    }
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no worker exit for {reason}"));
    }

    async fn fenced(mut session: RemoteWorker, events: &Path) {
        // This liveness fixture holds the step queue without servicing
        // it. Abandoning Poll fences the sequence. Closing the fleet
        // must still wait for pipe EOF and the worker process exit.
        assert!(
            timeout(Duration::from_millis(100), session.controller().poll(1))
                .await
                .is_err()
        );
        assert!(
            Fleet::new(vec![Member::new(session)])
                .close()
                .await
                .is_err()
        );
        assert!(fs::read_dir(events).unwrap().any(|e| {
            e.unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with("-PipeClosed")
        }));
        exited(events, "PipeClosed").await;
    }

    pub async fn local() {
        let payload = Payload::current(Platform::current().unwrap(), build()).unwrap();
        let worker = RemoteWorker::local(&build(), &payload.sha256(), None)
            .await
            .unwrap();
        fenced(worker, Path::new("events")).await;
    }

    pub async fn controller() {
        for forward in [false, true] {
            let temp = tempfile::Builder::new()
                .permissions(fs::Permissions::from_mode(0o700))
                .tempdir_in("/tmp")
                .unwrap();
            let dir = temp.path();
            let events = dir.join("events");
            fs::create_dir(&events).unwrap();
            let (mut daemon, port) = sshd::server(dir, forward).await;
            sshd::pin(dir, port);
            let host = SshHost::new("fixture", Some(dir.join("config"))).unwrap();
            let platform = host.platform().await.unwrap();
            let image = WorkerImage::new(Payload::current(platform, build()).unwrap()).unwrap();
            let installed = dir.join("bin/spt");
            let stage = dir.join("stage with spaces");
            fs::create_dir(&stage).unwrap();
            let dest = stage.to_str();
            let exe = "/proc/self/exe";
            if !forward {
                fs::copy(exe, &installed).unwrap();
                let staged = host.stage(&image, dest).await.unwrap();
                assert!(staged.launch(&build()).await.is_err());
                exited(&events, "PipeClosed").await;
                daemon.kill().await.unwrap();
                println!("denied forwarding closed the lifetime pipe");
                continue;
            }

            let local = dir.join("spt-local-fixture");
            fs::copy(exe, &local).unwrap();
            assert!(
                tokio::process::Command::new(local)
                    .current_dir(dir)
                    .arg("--local-fixture")
                    .kill_on_drop(true)
                    .status()
                    .await
                    .unwrap()
                    .success()
            );
            println!("fenced local session drained and exited before returning failure");

            let uploaded = host.stage(&image, dest).await.unwrap();
            assert!(!uploaded.preinstalled());
            assert!(fs::read_dir(&stage).unwrap().next().is_none());
            let mut session = uploaded
                .launch_with_slice(&build(), Some("bench-io.slice"))
                .await
                .unwrap();
            fs::remove_file(events.join("slice-received"))
                .expect("missing slice on uploaded worker");
            assert_eq!(session.build(), &build());
            assert_eq!(session.lease(), LEASE);
            for _ in 0..4 {
                sleep(Duration::from_secs(1)).await;
                session.heartbeat().await.unwrap();
            }
            Fleet::new(vec![Member::new(session)])
                .close()
                .await
                .unwrap();
            exited(&events, "Cancelled").await;
            println!("uploaded worker heartbeats, cancellation and exit confirmed");

            fs::copy(exe, &installed).unwrap();
            let staged = host.stage(&image, dest).await.unwrap();
            let invalid = "bench.slice\nlaunch";
            let expected = spt_core::validate_system_slice(invalid).unwrap_err();
            assert_eq!(
                staged
                    .launch_with_slice(&build(), Some(invalid))
                    .await
                    .err(),
                Some(expected)
            );
            assert!(fs::read_dir(&events).unwrap().next().is_none());
            let staged = host.stage(&image, dest).await.unwrap();
            let mut wrong = build();
            wrong.features.clear();
            assert_eq!(
                staged.launch(&wrong).await.err(),
                Some("incompatible worker build before launch")
            );
            assert!(fs::read_dir(&events).unwrap().next().is_none());

            let staged = host.stage(&image, dest).await.unwrap();
            assert!(staged.preinstalled());
            fs::rename(&installed, dir.join("held")).unwrap();
            fs::write(&installed, b"changed path").unwrap();
            let mut session = staged.launch(&build()).await.unwrap();
            session.heartbeat().await.unwrap();
            drop(session);
            exited(&events, "PipeClosed").await;
            println!("installed descriptor held across rename and channel loss");

            fs::rename(dir.join("held"), &installed).unwrap();
            let staged = host.stage(&image, dest).await.unwrap();
            fenced(staged.launch(&build()).await.unwrap(), &events).await;
            println!("fenced session drained through EOF before returning failure");

            let staged = host.stage(&image, dest).await.unwrap();
            let peer = host.stage(&image, dest).await.unwrap();
            let record = build();
            let (mut first, mut second) =
                tokio::try_join!(staged.launch(&record), peer.launch(&record)).unwrap();
            tokio::try_join!(first.heartbeat(), second.heartbeat()).unwrap();
            drop(first);
            exited(&events, "PipeClosed").await;
            second.heartbeat().await.unwrap();
            fs::File::create_new(events.join("fail-exit")).unwrap();
            assert_eq!(second.cancel(WAIT).await, Err("worker SSH command failed"));
            exited(&events, "Cancelled").await;
            fs::remove_file(events.join("fail-exit")).unwrap();
            println!("sibling survived disconnect and failed exit overrode cancel acknowledgement");

            let staged = host.stage(&image, dest).await.unwrap();
            let mut session = staged.launch(&build()).await.unwrap();
            exited(&events, "LeaseExpired").await;
            assert!(session.heartbeat().await.is_err());
            drop(session);
            println!("lease expiry confirmed with the lifetime pipe open");

            let staged = host.stage(&image, dest).await.unwrap();
            fs::OpenOptions::new()
                .append(true)
                .open(&installed)
                .unwrap()
                .write_all(&[0])
                .unwrap();
            assert_eq!(
                staged.launch(&build()).await.err(),
                Some("running worker executable digest mismatch")
            );
            exited(&events, "refused").await;
            assert!(fs::read_dir(&events).unwrap().next().is_none());
            assert!(fs::read_dir(&stage).unwrap().next().is_none());
            daemon.kill().await.unwrap();
            println!("changed executable and incompatible entry rejected");
        }
    }
}
