# Native worker verification and staging

This internal library checks a Linux worker executable before staging or
reuse. [Native verification](../../README.md#verify-native-worker-sessions)
uses the same executable for the controller and workers on matching Linux
platforms. Each remote check reads the platform from the staging channel
before authorizing an upload. A local check starts `/proc/self/exe` in a
dedicated session and checks its digest before sending the key.

The `controller` feature uses standard child processes, nonblocking
Unix pipes and a blocking pool for Windows pipe handles. The `ssh`
feature also enables the standalone example. Tests and examples use
Tokio's `process` feature. Keep that feature out of shipping binaries
because it adds a shared orphan queue check to every Unix I/O runtime
park, including the engine shards. Build the executable separately with
`cargo build --locked -p spt-bin` for engine measurements.

1. Use `SshHost::platform` to authenticate the host and parse `uname -sm`.
   The supported machines are x86-64 and Arm64.
2. For a matching Linux build, call `Payload::current` with the running
   binary's own Engine Build Information. It reads `/proc/self/exe` and
   keeps that file open. A source archive build with unknown dirty state
   cannot supply a complete record for self-staging.
3. For another platform, a controller with a complete release record can
   call `Payload::download`. It selects the Linux gzip asset for that
   exact version from the project's GitHub release. As in the Go updater,
   omit the tag's leading `v` from the version. Release versions exclude
   `+build` metadata and prereleases start with a letter or digit.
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

The asset names and [extraction bounds](../spt-release/src/archive.rs) are those of
`spt update`. The archive checksum and the executable digest cover
different bytes. A version match alone cannot establish either digest.

## Download a Linux release

The library fetches `SHA256SUMS` on each call, even on a cache hit.
It uses HTTPS without credentials, through the HTTP proxy of the environment if there is one. The process environment's
`SSL_CERT_FILE` or `SSL_CERT_DIR` overrides the platform trust store.
Use trusted paths. The downloader accepts up to four redirects per asset
with exact HTTPS authorities among `github.com`,
`release-assets.githubusercontent.com` and `objects.githubusercontent.com`.
The call has a shared 180-second deadline. Limits are 1 MiB for checksums,
100 MiB for the gzip archive and 250 MiB for the decoded executable.

Pass an existing private directory by absolute path to enable the optional
cache. Relative paths disable caching. There is no automatic eviction.
A local decode or cache write already in progress can finish after the
caller cancels or times out. Abrupt termination may leave a temporary
file. Only verified archives under their final names are reused.

The archive name is its expected SHA-256 in hex followed by `.gz`.
A miss or invalid entry triggers a download. Cache writes are best effort
and never replace an existing path. Delete a corrupt entry to allow it
to be cached again. Each use goes through `Payload::release`, which
requires a unique matching checksum, a single gzip member and the expected
Linux ELF architecture. The OS loader still checks executability. Callers
providing their own bytes to `Payload::release` must authenticate the
checksum list and bound downloads themselves.

For remote-only verification, a release controller selects the first
reachable Linux platform in the host list and checks all participants
against one executable. On a different controller platform the first
digest-verified staged build supplies the Linux reference. A local
participant or a development controller always requires self-staging.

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
stop the group, including helpers that remain in it. On Windows the controller
creates each child suspended and assigns it to a private job before
resuming it. Closing the job stops the client and its descendants.
Windows builds require Rust 1.100 or later for the main thread handle.
If the controller cannot create or assign the job, launch fails.

The remote upload wait expires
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

Send heartbeats well within `RemoteWorker::lease()`. For a confirmed
shutdown, call `RemoteWorker::cancel` with an exit timeout that allows
for drain. If the command channel has failed, this still closes the
lifetime pipe and waits for the worker to exit. Success requires both
an acknowledgement and a clean process exit. Lease expiry and pipe loss independently stop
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
seconds. Shutdown allows 30 seconds or the admitted engine's
`load.op.wait.limit` plus five seconds, whichever is longer. The extra
time covers stop detection and cleanup. Cancellation with a clean
drain exits 0. Setup failure, launch pipe loss, opening timeout and lease
expiry exit 1. Invalid arguments exit 2.

A trusted launcher can access the [step protocol](../spt-cluster/README.md#step-admission)
through `RemoteWorker::controller`. Local launches use `/` and a minimal
environment with the system bus override preserved for placement. Native
workers set umask `0077` and create private step directories under a
session directory in `/tmp`. The supervisor removes that directory even
when a step times out. The incoming inventory limit is 64 GiB per step. Provide sufficient
space for the inventory, output and log files. A hard kill or host crash
can leave temporary files. SIGINT and SIGTERM request the same bounded
drain. The first shutdown trigger determines the exit reason. Neither
signal confirms completion.

Worker settings can include S3 credentials. Send them only to trusted
hosts. The worker does not load CLI profiles or evaluate JavaScript.
It validates received inventory rows and driver settings before voting
to start. The first storage request, including a bucket check, follows
explicit admission. The [Linux canary](examples/ssh_launch.rs) and
`spt verify` exercise session liveness without issuing work.

## Tests

From the Rust workspace run `cargo test --locked -p spt-orchestrator`.
On Linux x86-64 or arm64, `cargo test --locked -p spt-bin --test worker_session`
exercises the native binary with util-linux `setsid` and GNU coreutils.
The full lease timeout, stalled PUT shutdown and real system scope tests are opt-in.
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
