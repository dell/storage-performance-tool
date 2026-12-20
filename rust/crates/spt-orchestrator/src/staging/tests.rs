use super::*;
use crate::tests::gzip;
use aws_lc_rs::digest::{SHA256, digest};
use std::{
    fs, net::TcpListener, os::unix::fs::PermissionsExt, path::Path, process::Command as StdCommand,
};
use tokio::time::sleep;

fn generate_key(dir: &Path, name: &str) {
    assert!(
        StdCommand::new("ssh-keygen")
            .current_dir(dir)
            .args(["-q", "-t", "ed25519", "-N", "", "-C", "fixture", "-f", name])
            .status()
            .unwrap()
            .success()
    );
}

// Real OpenSSH, no default keys, inherited agent, host profiles or external bind.
async fn server(dir: &Path) -> (Child, SshHost) {
    generate_key(dir, "host");
    generate_key(dir, "client");
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let root = dir.display();
    fs::create_dir(dir.join("bin")).unwrap();
    // StrictModes would reject the world-writable /tmp ancestor of this
    // isolated 0700 fixture. Only its fresh public key can authenticate.
    fs::write(
        dir.join("sshd"),
        format!(
            "ListenAddress 127.0.0.1
Port {port}
HostKey {root}/host
PidFile {root}/pid
AuthorizedKeysFile {root}/client.pub
AuthenticationMethods publickey
StrictModes no
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
PermitUserRC no
DisableForwarding yes
SetEnv PATH={root}/bin:/usr/bin:/bin HOME={root}
Subsystem sftp internal-sftp
"
        ),
    )
    .unwrap();
    fs::write(
        dir.join("config"),
        format!(
            "Host fixture
 HostName 127.0.0.1
 Port {port}
 IdentityFile {root}/client
 IdentitiesOnly yes
 IdentityAgent none
 UserKnownHostsFile {root}/known
 GlobalKnownHostsFile /dev/null
"
        ),
    )
    .unwrap();
    let mut server = Command::new("/usr/sbin/sshd")
        .args(["-D", "-f"])
        .arg(dir.join("sshd"))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let host = SshHost::new("fixture", Some(dir.join("config"))).unwrap();
    for _ in 0..100 {
        assert!(server.try_wait().unwrap().is_none(), "fixture sshd exited");
        if dir.join("pid").exists() {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(dir.join("pid").exists());
    // No trust on first use.
    assert_eq!(host.platform().await.err(), Some(SSH_FAILURE));
    fs::write(
        dir.join("known"),
        format!(
            "[127.0.0.1]:{port} {}",
            fs::read_to_string(dir.join("host.pub")).unwrap()
        ),
    )
    .unwrap();
    (server, host)
}

fn fixture(dir: &Path, platform: Platform) -> (WorkerImage, EngineBuildInfo) {
    let mut record = EngineBuildInfo::current(vec!["s3".into()]);
    record.development = false;
    record.source_dirty = Some(false);
    record.revision = "a".repeat(40);
    record.build_time = "2026-12-20T00:00:00Z".into();
    let json = serde_json::to_string(&record).unwrap();
    fs::write(
        dir.join("fixture.rs"),
        format!(
            r#"fn main() {{
        assert!(std::env::args().skip(1).eq(["version","--json"].map(String::from)));
        println!("{{}}", {json:?});
    }}"#
        ),
    )
    .unwrap();
    assert!(
        StdCommand::new("rustc")
            .current_dir(dir)
            .args(["--edition=2024", "fixture.rs", "-o", "worker"])
            .status()
            .unwrap()
            .success()
    );
    let archive = gzip(&fs::read(dir.join("worker")).unwrap());
    let name = platform.release_name(&record.version).unwrap();
    let sums = format!("{}  {name}", hex::encode(digest(&SHA256, &archive)));
    let payload = Payload::release(platform, &record.version, &sums, &archive).unwrap();
    (WorkerImage::new(payload).unwrap(), record)
}

fn no_fragments(path: &Path) -> bool {
    fs::read_dir(path)
        .unwrap()
        .all(|e| e.unwrap().file_name() == "keep")
}

#[tokio::test]
#[ignore = "Linux loopback OpenSSH fixture with sshd, rustc and noexec /run/lock"]
async fn loopback_staging() {
    let root = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .unwrap();
    let dir = root.path();
    let (mut sshd, mut host) = server(dir).await;
    let platform = host.platform().await.unwrap();
    let (image, record) = fixture(dir, platform);
    let stage = dir.join("stage with spaces");
    fs::create_dir(&stage).unwrap();
    fs::write(stage.join("keep"), "sentinel").unwrap();
    let dest = stage.to_str();
    let installed = dir.join("bin/spt");
    fs::write(
        &installed,
        format!("#!/bin/sh\ntouch {}/unexpected\n", dir.display()),
    )
    .unwrap();
    fs::set_permissions(&installed, fs::Permissions::from_mode(0o700)).unwrap();
    let (a, b) = tokio::join!(host.stage(&image, dest), host.stage(&image, dest));
    for worker in [a.unwrap(), b.unwrap()] {
        assert!(!worker.preinstalled());
        assert_eq!(worker.build(), &record);
        worker.release().await.unwrap();
    }
    assert!(no_fragments(&stage));
    assert!(!dir.join("unexpected").exists());
    assert_eq!(
        host.stage(&image, Some("/run/lock")).await.err(),
        Some("worker staging directory unavailable or noexec")
    );
    let noexec = tempfile::tempdir_in("/run/lock").unwrap();
    std::os::unix::fs::symlink(noexec.path(), dir.join(".cache")).unwrap();
    let default = host.stage(&image, None).await.unwrap();
    assert!(fs::read_dir(noexec.path()).unwrap().next().is_none());
    assert!(!default.preinstalled());
    default.release().await.unwrap();

    fs::copy(dir.join("worker"), &installed).unwrap();
    let worker = host.stage(&image, Some("/run/lock")).await.unwrap();
    assert!(worker.preinstalled());
    assert_eq!(worker.build(), &record);
    worker.release().await.unwrap();
    fs::remove_file(installed).unwrap();

    // Abort only after SFTP has actually written part of the payload.
    host.slow = true;
    {
        let staging = host.stage(&image, dest);
        tokio::pin!(staging);
        let observe = async {
            loop {
                if fs::read_dir(&stage).unwrap().any(|e| {
                    e.unwrap()
                        .path()
                        .join("upload")
                        .metadata()
                        .is_ok_and(|m| m.len() > 0)
                }) {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            _ = &mut staging => panic!("upload stopped before interruption"),
            result = timeout(Duration::from_secs(10),observe) => result.unwrap(),
        }
    }
    timeout(Duration::from_secs(5), async {
        while !no_fragments(&stage) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("abandoned remote upload");
    host.slow = false;
    // Even a syntactically valid, executable file must be refused when altered.
    fs::write(
        image.local.path().join("payload"),
        format!("#!/bin/sh\ntouch {}/unexpected\n", dir.display()),
    )
    .unwrap();
    assert_eq!(
        host.stage(&image, dest).await.err(),
        Some("worker executable digest mismatch")
    );
    assert!(!dir.join("unexpected").exists());
    assert!(no_fragments(&stage));
    assert_eq!(fs::read_to_string(stage.join("keep")).unwrap(), "sentinel");
    sshd.kill().await.unwrap();
}

#[tokio::test]
#[ignore = "Linux OpenSSH sftp client with a local transport stub"]
async fn sftp_timeout_stops_the_transport_helper() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let helper = root.path().join("transport");
    fs::write(&helper, "#!/bin/sh\necho ready >&2\nexec /bin/sleep 10\n").unwrap();
    fs::set_permissions(&helper, fs::Permissions::from_mode(0o700)).unwrap();
    // Use a real sftp parent but no server, network or SSH configuration.
    let mut command = Command::new("/usr/bin/sftp");
    command
        .env_clear()
        .current_dir(root.path())
        .arg("-S")
        .arg(&helper)
        .args(["-F", "/dev/null", "-b", "-", "--", "fixture"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut process = ClientProcess::spawn(&mut command).unwrap();
    let mut output = BufReader::new(process.0.stderr.take().unwrap());
    let mut line = String::new();
    timeout(Duration::from_secs(3), output.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(line, "ready\n");
    assert!(
        timeout(Duration::from_millis(50), async move {
            process.check_exit("unexpected sftp failure").await
        })
        .await
        .is_err()
    );
    // Both the transport helper and its parent hold the write end.
    timeout(Duration::from_secs(2), output.read_to_end(&mut Vec::new()))
        .await
        .expect("sftp transport still holds stderr after timeout")
        .unwrap();
}
