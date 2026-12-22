use super::{Result, SSH_FAILURE, io};

#[cfg(windows)]
#[path = "process/windows.rs"]
mod platform;
#[cfg(unix)]
#[path = "process/unix.rs"]
mod platform;
pub(super) use platform::*;

impl ClientProcess {
    pub(super) async fn check_exit(&mut self, failure: &'static str) -> Result<()> {
        match self.wait().await {
            Ok(status) if status.success() => Ok(()),
            Ok(status) if status.code() == Some(255) => Err(SSH_FAILURE),
            _ => Err(failure),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::Read, process::Stdio, time::Duration};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        time::timeout,
    };

    const ROLE: &str = "SPT_TEST_PIPE_ROLE";

    fn fixture(role: &str) -> Command {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "staging::process::tests::pipe_fixture",
                "--nocapture",
            ])
            .env(ROLE, role)
            .stderr(Stdio::null());
        command
    }

    // Re-exec the test harness so all platforms exercise the same child and
    // grandchild without shell tools, credentials or a running SSH server.
    #[test]
    fn pipe_fixture() {
        match std::env::var(ROLE).as_deref() {
            Ok("client") => {
                let mut input = [0; 5];
                std::io::stdin().read_exact(&mut input).unwrap();
                assert_eq!(&input, b"start");
                fixture("helper").stdin(Stdio::null()).status().unwrap();
            }
            Ok("helper") => {
                println!("helper owns stdout");
                std::thread::sleep(Duration::from_secs(20));
            }
            _ => {}
        }
    }

    #[tokio::test]
    async fn dropping_client_closes_inherited_helper_pipe() {
        timeout(Duration::from_secs(10), async {
            let mut child = ClientProcess::spawn(
                fixture("client")
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped()),
            )
            .unwrap();
            let mut tx = child.input().unwrap();
            let mut rx = BufReader::new(child.output().unwrap());
            tx.write_all(b"start").await.unwrap();
            tx.flush().await.unwrap();
            let mut line = String::new();
            loop {
                line.clear();
                assert_ne!(rx.read_line(&mut line).await.unwrap(), 0);
                if line.contains("helper owns stdout") {
                    break;
                }
            }
            drop(child);
            rx.read_to_end(&mut Vec::new()).await.unwrap();
        })
        .await
        .expect("helper retained a pipe after cancellation");
    }
}
