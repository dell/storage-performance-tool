# Native worker binary verification

This internal library checks a Linux worker executable before staging or
reuse. The CLI does not yet launch remote workers.

1. Authenticate the host and pass the output of `uname -sm` to
   `Platform::from_uname`. The supported machines are x86-64 and Arm64.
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
4. Use `Payload::reader` for transfers. Each call rewinds the same file.
   Finish one transfer before reusing that payload for another.
   Obtain the remote executable's SHA-256 independently and pass its
   64 hex digits to `Payload::match_digest`. Check the exact file that
   will run before issuing even a version command. Use an owned, private
   staging directory or a trusted preinstalled path and prevent
   replacement between the check and execution.
5. Pass the matching executable's `version --json` output to
   `MatchedPayload::verify_build`. A copy of the controller must match its
   native build record. A release must report the requested version,
   platform and a complete release record. Use the actual Linux Entry
   Node record for the [session check](../spt-cluster/README.md#worker-session)
   and retain each participant's record for the fleet assessment.

The [asset names](../../../cli/internal/update/artifact.go) and
[extraction bounds](../../../cli/internal/update/archive.go) follow the
Go updater. The archive checksum and the executable digest cover
different bytes. A version match alone cannot establish either digest.
Downloading, SSH, SFTP, publication and process management remain outside
these checks.

Run `cargo test --locked -p spt-orchestrator` from the Rust workspace.
