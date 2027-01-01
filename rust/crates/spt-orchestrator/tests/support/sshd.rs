use std::{fs, net::TcpListener, path::Path, process::Command as StdCommand, time::Duration};
use tokio::{
    process::{Child, Command},
    time::sleep,
};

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
pub async fn server(dir: &Path, forwarding: bool) -> (Child, u16) {
    generate_key(dir, "host");
    generate_key(dir, "client");
    fs::create_dir(dir.join("bin")).unwrap();
    for _ in 0..5 {
        if let Some(found) = listen(dir, forwarding).await {
            return found;
        }
    }
    panic!("fixture sshd exited");
}

/// Nothing if somebody else took the port before the server did.
async fn listen(dir: &Path, forwarding: bool) -> Option<(Child, u16)> {
    let policy = if forwarding {
        "AllowTcpForwarding local\nPermitOpen 127.0.0.1:*\nAllowAgentForwarding no\nAllowStreamLocalForwarding no"
    } else {
        "DisableForwarding yes"
    };
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let root = dir.display();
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
{policy}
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
    for _ in 0..100 {
        if server.try_wait().unwrap().is_some() {
            return None;
        }
        if dir.join("pid").exists() {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(dir.join("pid").exists());
    Some((server, port))
}

pub fn pin(dir: &Path, port: u16) {
    fs::write(
        dir.join("known"),
        format!(
            "[127.0.0.1]:{port} {}",
            fs::read_to_string(dir.join("host.pub")).unwrap()
        ),
    )
    .unwrap();
}
