# Native RDMA runtime

The default Linux glibc build of `spt-bin` includes this crate through
its `rdma` feature. The minimal build (`--no-default-features`) and
musl builds omit it. The `s3-rdma` build feature identifies support
for [S3 over RDMA](../../README.md#run-s3-over-rdma).

On an eligible worker, [verification](../../README.md#estimate-rdma-pool-demand)
with `--use-rdma` checks for `libibverbs.so.1`, `libmlx5.so.1` and
`librdmacm.so.1` through the system dynamic loader. It resolves the
required exports under IBVERBS_1.1, IBVERBS_1.11, MLX5_1.3, MLX5_1.8
and RDMACM_1.0. These include the exported `ibv_reg_mr`,
`ibv_query_port`, `_ibv_query_gid_ex` and `mlx5dv_create_qp` functions.
The binary has no link-time dependency on those libraries. Symbol
resolution alone cannot establish device or transport compatibility.

The worker rechecks the selected mlx5 port 1 RoCE v2 GID against the
live interface index and IPv4 address. Verification creates a local
DC target, transitions it to ready-to-receive, reports the active MTU
and tears the queues down in reverse order. It registers no workload
buffers and sends no requests to the storage service.

## Worker admission

The driver and verification use the same selected GID and uverbs
permission checks. The worker opens every planned DC target before it
pre-warms the first pool. An admission error releases the earlier
targets and any buffers already registered. It says whether the device
is unavailable or was refused, since only the former may fall back to
HTTP. A failed provider call counts as unavailable only if its error code
says that the device cannot do this. Each concurrent driver keeps its own pool on each selected NIC,
shared by all I/O threads. A completed transfer can return to its
original pool only. When every buffer is in use, transfers wait in the
order in which they asked, whatever their size. A size that can never
fit fails at once. A failed cleanup ends every wait.

## Pool lifetime

One engine account covers a step. Steps that run at the same time in one
process have an account each, and a later one gets no memory that the pools of
others may still map, so that together they leave the reserve free. Preparation recomputes
[pool demand](../spt-nic/README.md#pool-demand) with the selected page
size, then checks locked memory and the per-driver allocations. Each
pool has a separate limit. Outstanding mappings reduce both available
memory and locked-memory headroom. When the budget falls short in
warning mode, drivers share the available whole mappings in order of
increasing need. Ties favor the earlier driver. Each NIC gets an equal
share, but no more than its own permits need. Together the limits never
exceed the budget or the locked memory, so no NIC waits for memory that
another one holds idle. A driver can receive zero if its smallest
registration will not fit on every NIC. Unknown contributions share
the remaining capacity in units of the minimum page-rounded class. If
nothing remains for them, only the warning mode continues. Warnings do
not raise any limit. Anonymous
mappings use a transparent huge-page hint by default. Explicit 2 MiB or
1 GiB pages require prior provisioning. The allocator changes no host
settings and does not fall back to smaller pages.

Each registration retains its mapping, protection domain, device
context and runtime. An exclusive lease keeps these alive when a pool
closes. Return a lease only to its original pool, after the device has
stopped using it. Call `close` to check deregistration explicitly.
A failed deregistration retains the registration, memory and charge
until worker exit. An unsuccessful unmap also retains its charge.
A buffer whose request was not confirmed is deregistered and its memory
freed, but its address range stays reserved until worker exit. Such
ranges count towards an address-space limit and, when other mappings lie
between them, towards the host's limit on mappings.
A failed queue, domain or device teardown also retains the dependencies
that the provider may still use. Any such cleanup failure blocks new
RDMA work across the process until worker restart. Each buffer uses a power-of-two class from 1 MiB to
1 GiB. A request takes the smallest idle buffer that fits. A larger request can evict smaller idle registrations if the
released pages would leave enough room for the new mapping.

## S3 transfer protocol

The internal driver uses a preconnected S3 client for a whole-object
GET or PUT. It signs the remote memory token with the request and sends
no HTTP payload. The caller keeps ownership of the connection and must
select a trusted storage service. Never log a token. It grants access
to registered memory.

An accepted reply must have an empty HTTP body. A GET also needs an
exact byte count unless the caller explicitly enables legacy assumed
counts. A declined PUT fails. With fallback enabled, a declined GET
counts the HTTP body separately. No request is replayed. A cancelled
or failed exchange retires its registration. A successful exchange
returns a consumed proposal. Reuse requires the caller to establish
that all remote access has ended. The engine takes a complete final
response as that proof, as v5 does. After an error or a timeout the
server may still hold the token, so the buffer is deregistered. A
provider may later issue the same key again. The address range therefore
stays reserved, without memory, until the process exits. No other
registration can then match both parts of the old token.

An integrity read fills the used part of the buffer with a random sequence
before the token leaves. Bytes that the server leaves out of its transfer
then match the object only by chance. This costs one pass over the memory per
read, outside its latency. Such a buffer returns to its pool only after its
content has proved to be right.

## Checks

Run from the Rust workspace on Linux glibc.

```sh
cargo test --locked -p spt-driver-rdma -p spt-driver-s3 --features spt-driver-s3/rdma
```

To compare the FFI field offsets and constants with installed Linux
rdma-core development headers, also run the following check.

```sh
cc -std=gnu11 -Wall -Werror -fsyntax-only crates/spt-driver-rdma/tests/abi.c
```

Two additional tests are opt-in. Run
`installed_runtime_matches_and_absent_device_is_refused` with the
three libraries installed. Run
`unprovisioned_huge_pages_never_fall_back_and_restore_charges` only
on hosts without configured 2 MiB huge pages or overcommit. Supply
the test name followed by `-- --ignored` to the command above.

These tests use real anonymous mappings and a substitute registration
provider. To run the unmodified binary end to end, use the following
command. It needs Python 3, a C compiler and permission to lock 64 MiB of
memory (`ulimit -l`).

```sh
cargo build --locked -p spt-bin
python3 tests/rdma.py target/debug/spt
python3 tests/rdma_integrity.py target/debug/spt
```

It compiles a substitute for the three libraries. A loopback S3 server
can reach registered memory only through that substitute, which checks
the key, bounds and state of every access. The cases cover payload
content, buffer reuse, declined and failed requests, access after a
timeout, device and cleanup failures, pool shortfall and a separate
worker process. The second file proves integrity evidence for objects in
registered memory. They do not establish compatibility with an adapter or
any performance.
