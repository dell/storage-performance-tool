# Native worker verification and staging

This internal library checks a Linux worker executable before staging or
reuse. The CLI does not yet launch remote workers.

1. Use `SshHost::platform` to authenticate the host and parse `uname -sm`.
   The supported machines are x86-64 and Arm64.
2. For a matching Linux build, call `Payload::current` with the running
   binary's own Engine Build Information. It reads `/proc/self/exe` and
   keeps that file open. A source archive build with unknown dirty state
   cannot supply a complete record for self-staging. For a different
   controller platform, use `Platform::release_name` to select
   the exact gzip asset for the required version and architecture.
   As in the Go updater, omit the tag's leading `v`. Release versions
   exclude `+build` metadata and prereleases start with a letter or digit.
3. Supply the trusted release's `SHA256SUMS` and archive to
   `Payload::release`. The caller must authenticate the release source
   and cap downloads before buffering them. The library accepts at most
   1 MiB of checksums, 100 MiB of compressed data and 250 MiB of decoded
   data. It requires one matching checksum and one gzip member. The ELF
   header check verifies the platform. The OS loader still determines
   whether the executable can run.
4. Call `WorkerImage::new` once per payload on a blocking thread. It
   creates a private upload copy. Budget local disk space for one extra
   executable, including when checking preinstalled binaries. Concurrent
   `SshHost::stage` calls can share that image. Each verifies the platform
   again and reads the remote digest before issuing a version command.
5. Inspect `StagedWorker::build` after verification. A controller copy
   must match its native build record. A release must report the requested
   version, platform and a complete release record. Use the actual Linux Entry
   Node record for the [session check](../spt-cluster/README.md#worker-session)
   and retain each participant's record for the fleet assessment.

The [asset names](../../../cli/internal/update/artifact.go) and
[extraction bounds](../../../cli/internal/update/archive.go) follow the
Go updater. The archive checksum and the executable digest cover
different bytes. A version match alone cannot establish either digest.

## Stage over OpenSSH

Use trusted local OpenSSH clients (`ssh` and `sftp`), configuration and
known hosts. Pass `host` or `user@host` and optionally an absolute SSH
configuration file to `SshHost::new`. Use a host alias for a custom port.
Both channels require batch authentication and strict host key checks.
The remote account needs a POSIX shell, Linux procfs, GNU coreutils and
an SFTP subsystem with the same filesystem view. The SSH account, its
PATH, preinstalled files and the staging parent must be trusted. Holding
an open descriptor protects against pathname replacement. It cannot
prevent another writer from modifying the same inode in place.

The remote [staging script](src/stage.sh) checks a readable, executable
`spt` on PATH. If no installation matches, the script probes the supplied
staging directory. Without an explicit directory, it tries the existing
`~/.cache` and falls back to `/tmp` if the cache path or filesystem is
unsuitable. It runs a copy of `/bin/true` to detect `noexec` and checks
that unlinking the open probe leaves no directory link. Some NFS mounts
retain a hidden link until the last close.

An explicit directory must already exist and pass both checks. Use
absolute Linux paths containing ASCII letters, digits, spaces, dots,
underscores, slashes and hyphens. Parent traversal is refused.

Each transfer uses a new private directory. The script opens the upload,
unlinks it, leaves and removes the directory, then hashes and executes
the held file. On EOF during transfer, cleanup retries once if the
upload appears while the directory is being removed. It leaves any
unexpected files alone.

The controller allows five minutes for staging. On Unix each SSH and
SFTP invocation has its own process group. Cancellation and timeout
stop the group, including helpers that remain in it. On Windows only
direct child termination is implemented. The remote upload wait expires
after 310 seconds even on a partition. A signal sent to the remote
shell alone can be deferred until that wait ends or stdin closes.
Abrupt loss of the remote
shell or host can still leave files. If the controller dies before
`WorkerImage` is dropped, its local temporary copy can also remain.
Call `StagedWorker::release` to
confirm SSH exit. The CLI, release downloader, process group launch and
step dispatch remain separate work.

From the Rust workspace run `cargo test --locked -p spt-orchestrator`.
On Linux the default tests exercise the staging protocol locally using
the shell, GNU coreutils and executable `/tmp`. One opt-in test checks
timeout cleanup with `/usr/bin/sftp` and a local transport stub. The
other needs `rustc`, OpenSSH clients, keygen, `/usr/sbin/sshd` and a writable, non-executable
`/run/lock`. It creates a loopback server with temporary keys and an
isolated configuration. It checks concurrent uploads, cancellation,
noexec fallback, preinstalled reuse and refusal of changed bytes.

```sh
cargo test --locked -p spt-orchestrator -- --include-ignored
```
