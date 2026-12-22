# Native NIC planning

The Linux reader collects local IPv4 prefixes from `getifaddrs`, interface
relationships and RDMA identifiers from sysfs, and gateway routes and
ARP and reverse-path settings from procfs. Unreadable optional values
remain unknown. The reader follows VLANs to their lower port and uses
the physical function and device port for PCI virtual functions.
Labelled IPv4 addresses belong to the parent interface. Four decimal
octets with leading zeroes retain their decimal values. The local
`nic-plan` command and the worker in `spt verify` use this same reader
and planner.

The planner accepts an inventory and a resolver. It retains the IPv4
address of each endpoint and reports ambiguity if a named NIC has more
than one matching source address. Use a source address to disambiguate.
An explicit list keeps the supplied order. Automatic selection considers
eligible interfaces in natural name order, takes one interface per
physical port for each endpoint, then keeps the fastest known tier.
If no speed is known, it keeps all remaining candidates.

Endpoints that have the same ordered NIC list form a group. Pairing
cycles through the shorter list until every member of both lists has
a path. Check `ok` before consuming a plan. A failed plan can contain
paths to help diagnose missing coverage.

The [v1 schema](../../../test-fixtures/nic-plan/nic-plan-v1.schema.json)
defines the report. It omits routes and wired Ethernet eligibility,
so reading the JSON alone cannot reconstruct the full host inputs.
`cargo test --locked -p spt-nic` checks both committed fixture documents,
including supplied RDMA capability results. The Linux reader leaves
DC support and active MTU unknown. No test here establishes RDMA
hardware qualification.

See the [command examples](../../README.md#inspect-linux-network-paths).

## Pool demand

The [request fixture](../../../test-fixtures/pool-demand/multipart-seed-request.json)
shows how to describe sequential steps, concurrent drivers and their
operations. A request carries size ranges or compact item summaries.
Keep credentials and private file contents out of requests. A report
includes the supplied step IDs, source labels and failure details.

The scanner retains bounds by power of two. A malformed record,
changed length, cancellation or expired scan discards the bounds.
For multipart writes, the part size caps the buffer size. Ranged
reads and transfers above the largest eligible class use no pool.
Known transfers use classes from 1 MiB to 1 GiB. Unknown operations
leave other contributions intact and prevent pre-warming that driver.

The estimate rounds each mapping to whole system pages. `peakBytes`
reports the largest sum of buffer sizes in any step. Each driver divides
its allocation equally among its NICs. Multiply the largest NIC charge
by the number of NICs, then sum those allocations across concurrent
drivers to get `poolsNeedBytes`. The largest such sum across sequential
steps gives `requiredBudgetBytes`. Two drivers each needing 2 MiB on
one NIC and 1 MiB on another need an 8 MiB budget for 6 MiB of buffers.
The [Java response](../../../test-fixtures/pool-demand/multipart-seed-response.json)
is the reference for operations, classes, counts, bytes and pre-warm
eligibility. Native budgets omit the JVM direct-memory multiplier,
floor and headroom. The planner performs no allocation or registration.
