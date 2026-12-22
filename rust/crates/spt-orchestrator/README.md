# Native worker verification and staging

This internal library checks a Linux worker executable before staging or
reuse. [Native verification](../../README.md#verify-native-worker-sessions)
uses the same executable for the controller and workers on matching Linux
platforms. Each remote check reads the platform from the staging channel
before authorizing an upload. A local check starts `/proc/self/exe` in a
dedicated session and checks its digest before sending the key.

The `linux-controller` feature uses standard child processes and async
Unix pipes. It checks for exit during teardown and reaps cancelled
children off the control runtime. The `ssh` feature enables the standalone
example and the experimental controller on other platforms.
Keep it out of the shipping binary. Tokio's `process` feature
adds a shared orphan queue check to every I/O runtime park, including
the engine shards. Tests also enable this feature for their child
processes. Build the executable separately with
`cargo build --locked -p spt-bin` for engine measurements.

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
The remote account needs a POSIX shell, Linux procfs, GNU coreutils,
`setsid --wait` from util-linux and an SFTP subsystem with the same
filesystem view. The SSH account, its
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
Abrupt loss of the remote shell or host can still leave files. If the controller dies before
`WorkerImage` is dropped, its local temporary copy can also remain.
Call `StagedWorker::release` to confirm SSH exit without launching.

## Launch a worker session

`StagedWorker::launch` consumes a staged worker. It checks the Entry
Node's build against the worker, then uses `setsid --wait` to execute
the verified descriptor in a dedicated Linux session. Both installed
and uploaded workers start in `/` with umask `0077`. Use absolute paths
for worker output.

Reserve stdout for the protocol from process start. The worker requires
a read-only stdin pipe and a separate write-only stdout pipe. Before
requesting a system slice it checks the session, process group, pipes
and build identity. `serve_session` checks them again and takes private
copies of the pipes that close on exec. It redirects all three standard
streams to `/dev/null` for the rest of that process, so a child cannot
hold the SSH channel open or interfere with the protocol. The worker
then hashes its running executable.
The controller compares that digest before sending a fresh launch key
through stdin. The shell never reads the key.

The worker returns its loopback port and ephemeral certificate through
the private reply pipe.
A second SSH client forwards a single stream with `ssh -W` to that port
on the same destination. This requires permission for local forwarding
to the worker's IPv4 loopback address. The controller opens no listening
port. The [session protocol](../spt-cluster/README.md#worker-session)
still verifies TLS, the key and both build records. The controller allows
30 seconds for launch. The tunnel and handshake must fit the worker's
five-second opening deadline once it binds. After TCP accept, TLS and
the first authenticated request have one second or half a lease,
whichever is shorter. Use a stable target for both SSH connections and
allow the launch channel to remain idle throughout the session.

Send heartbeats well within `RemoteWorker::lease()`. On a failed or
interrupted command, drop the handle to close both channels. For a
confirmed shutdown, call `RemoteWorker::cancel` with an exit timeout
that allows for drain. Success requires both an acknowledgement and a
clean SSH process exit. Lease expiry and pipe loss independently stop
the worker. A dropped handle alone supplies no proof of cleanup.

The native Linux x86-64 and arm64 binary accepts the launcher's private
`node --worker-session` invocation. The only optional argument is
`--cgroup-slice NAME.slice`, which places the worker before key exchange.
Use `StagedWorker::launch_with_slice` with a validated system slice name
to request placement for the remote process. The launcher sends the name
on the lifetime pipe. The worker rechecks the name and its actual cgroup
before replying with the digest. A failure stops launch before key
exchange. Plain `launch` keeps the worker in the SSH session's cgroup.
Neither path moves the controller or grants the worker extra permissions.
See [Linux system slices](../../README.md#isolate-an-engine-or-node-in-a-linux-system-slice)
for requirements.

Workers require a complete schema 2 build record. The lease lasts 15
seconds and the drain allowance is 30 seconds. Cancellation with a clean
drain exits 0. Setup failure, launch pipe loss, opening timeout and lease
expiry exit 1. Invalid arguments exit 2.

Both the native worker and the [Linux canary](examples/ssh_launch.rs) run
an idle callback. Release downloads and workload dispatch remain separate work.

## Tests

From the Rust workspace run `cargo test --locked -p spt-orchestrator`.
On Linux x86-64 or arm64, `cargo test --locked -p spt-bin --test worker_session`
exercises the native binary with util-linux `setsid` and GNU coreutils.
The full lease timeout and real system scope tests are opt-in.
Run `cargo test --locked -p spt-bin --test verify -- --include-ignored`
to include real upload, concurrent launches and installed worker reuse
with a disposable loopback sshd, keys and configuration.
The SSH canary checks the exact slice argument with a fixture worker.
It never requests scope privileges for the SSH server.
On Linux the default tests exercise the staging protocol locally using
the shell, util-linux, GNU coreutils and executable `/tmp`. One opt-in test checks
timeout cleanup with `/usr/bin/sftp` and a local transport stub. The
other needs `rustc`, OpenSSH clients, keygen, `/usr/sbin/sshd` and a writable, non-executable
`/run/lock`. It creates a loopback server with temporary keys and an
isolated configuration. It checks concurrent uploads, cancellation,
noexec fallback, preinstalled reuse and refusal of changed bytes.

```sh
cargo test --locked -p spt-orchestrator -- --include-ignored
```

Run the launch canary from a Linux Git checkout with the same OpenSSH
prerequisites, `setsid` and an executable `/tmp`. It runs a private
loopback server with forwarding disabled, then another allowing TCP
forwarding only to loopback. It checks child descriptor isolation,
accidental output, denied forwarding, changed executables, concurrent
sessions, controller loss, heartbeat expiry and clean and failed worker
exits.

```sh
cargo run --locked -p spt-orchestrator --features ssh --example ssh_launch
```
