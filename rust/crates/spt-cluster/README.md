# Linear step distribution

`LinearPlan::new` takes a resolved step configuration on the Entry Node.
Call `Config::for_step()` once on the Entry Node and apply the step overlays
and a shared step ID before planning. Multiple participants require a
nonblank ID. The planner validates the split and keeps a reference to
the original configuration.
Use `participants()` for the ordered identities and `slice(index)` to
materialize one private configuration at a time. Keep credentials out of
diagnostics by using `Config::redacted()`.

The Entry Node participates first and disables its local periodic output.
Every participant keeps the original concurrency, time limit and run ID.
Worker addresses include a port. Hostnames are compared in lowercase.
The planner accepts IPv4 addresses and hostnames, including an optional
port, and the CLI's comma-separated Host Overrides. Use lowercase `entry`
for the Entry Node and an explicit port for a worker named `entry`.
A scenario can clear inherited `load.step.node.addrs` or
`storage.net.interfaces` with `null`. The planner resolves overrides
before dropping the node list and override map. Storage endpoints stay
together unless slicing is enabled. In that case the greatest common
divisor of the endpoint and participant counts sets the number of groups.

For example, 10 operations across three participants give 4, 4 and 2.
Four operations give 2, 1 and 1 because a zero count would disable the
limit. Ordinary counts below the participant count fail. Metadata steps
requiring exact output use a balanced split and may use a shorter prefix
of participants. The planner supports these settings independently of
the driver's ability to run the workload.

The planner uses integer arithmetic for counts, including values above
2^53. It refuses ambiguous worker identities, a zero or overflowing
distributed serial stride, and positive failure or byte limits whose
Java ceiling split would disable the limit on a participant. For example,
a failure limit of four on three participants would yield 2, 2 and 0.
The planner refuses that split. Limits of three and five remain valid.

With the default seed, the planner gives each participant a distinct
nonzero random seed. This also applies when a scenario sets the naming
type to `null`, which the native generator treats as random. Preparing a
slice again keeps its seed.

An explicit literal seed gives every participant the same value in Java
and Rust. For an explicit seed expression such as `%{time:nanos()}`, Java
evaluates the expression on each participant. Native configuration
evaluates it once and shares the result. Both kinds of explicit seed can
produce identical object paths across native participants. Leave the seed
unset for independent random sequences.

This is an internal planning library. The executable continues to reject
distributed runs. Before dispatch, the coordinator must validate each
slice's driver settings, distribute inventories and apply worker access
controls. This crate does no remote I/O and grants no file, endpoint or
device access. Standalone DELETE and composite steps need separate plans.

Run `cargo test --locked -p spt-cluster` from the Rust workspace. The
[shared Java checks](../../../test-fixtures/native-config/README.md)
exercise the corresponding v5 methods. The in-process test runs three
mock steps independently and checks their item lists and terminal counts.
