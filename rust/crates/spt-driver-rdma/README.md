# Native RDMA runtime

The default Linux glibc build of `spt-bin` includes this crate through
its `rdma` feature. The minimal build (`--no-default-features`) and
musl builds omit it. The `rdma-preflight` build feature identifies
runtime inspection support. The CLI does not yet dispatch RDMA workloads.

On an eligible worker, [verification](../../README.md#estimate-rdma-pool-demand)
with `--use-rdma` checks for `libibverbs.so.1`, `libmlx5.so.1` and
`librdmacm.so.1` through the system dynamic loader. It resolves the
required exports under IBVERBS_1.1, MLX5_1.3 and RDMACM_1.0. This
includes the exported `ibv_reg_mr` and `ibv_query_port` functions.
The binary has no link-time dependency on those libraries. Symbol
resolution alone cannot establish device or transport compatibility.

## Pool lifetime

One engine account covers the worker process. Preparation recomputes
[pool demand](../spt-nic/README.md#pool-demand) with the selected page
size, then checks locked memory and the per-driver allocations. Each
pool has a separate limit. Outstanding mappings reduce both available
memory and locked-memory headroom. When the budget falls short in
warning mode, smaller requests are satisfied first and remaining drivers
split the balance equally. When known needs fit, unknown contributions
share the spare capacity. Warnings do not raise any limit. Anonymous
mappings use a transparent huge-page hint by default. Explicit 2 MiB or
1 GiB pages require prior provisioning. The allocator changes no host
settings and does not fall back to smaller pages.

Each registration retains its mapping, protection domain, device
context and runtime. An exclusive lease keeps these alive when a pool
closes. Return a lease only to its original pool, after the device has
stopped using it. Call `close` to check deregistration explicitly.
A failed deregistration retains the registration, memory and charge
until worker exit. An unsuccessful unmap also retains its charge.
Either failure blocks further admission and buffer acquisition until
worker restart. Each buffer uses a power-of-two class from 1 MiB to
1 GiB. Larger requests can evict idle smaller registrations.

## Checks

Run from the Rust workspace on Linux glibc.

```sh
cargo test --locked -p spt-driver-rdma
```

Two additional tests are opt-in. Run
`installed_runtime_matches_and_absent_device_is_refused` with the
three libraries installed. Run
`unprovisioned_huge_pages_never_fall_back_and_restore_charges` only
on hosts without configured 2 MiB huge pages or overcommit. Supply
the test name followed by `-- --ignored` to the command above.

The tests use real anonymous mappings and a substitute registration
provider. No RDMA device, data transfer or performance qualification
is implied.
