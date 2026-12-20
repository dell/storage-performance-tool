# Cross-language configuration checks

All inputs are synthetic. No storage target, credentials or environment file
is required. Run these commands from the repository root.

```sh
test-fixtures/native-config/generate.sh
git diff --exit-code -- test-fixtures/native-config/scenarios.json
(cd engine && ./gradlew -I ../test-fixtures/native-config/compare.gradle :core:spt-base:compareNativeConfig)
(cd rust && cargo test --locked -p spt-config)
```

The generator uses a Go test overlay and Node.js to capture the actual Go
defaults and the ordered configuration objects from the generated write,
count read and duration read scripts. Its load and sleep functions are stubs.
Both read variants recycle the supplied inventory and disable provisioning.

The Java check loads all twelve schema/default pairs using Confuse and
`ConfigUtil`, verifies the embedded resource snapshot, runs [cases.json](cases.json)
through `CliArgUtil`, alias resolution, validation and the real setters,
then compares each generated workload's full tree with its engine flags.
It also checks typed runtime getters and [expressions.json](expressions.json)
with the engine's composite expression builder. The Rust test uses the same
cases, expressions and [scenario overlays](scenarios.json). These checks
exercise configuration only. CLI exits and workload execution require the
integrated binary.

## Linear step slices

The same Gradle task runs [slices.json](slices.json) against the Java
Entry Node's participant selection and configuration slicing methods.
The Java client stays dormant. No RMI or storage driver starts.
Run `(cd rust && cargo test --locked -p spt-cluster)` for the Rust side.
Each expected path lists its values in participant order, Entry Node first.
The cases cover a ceiling split, a balanced fallback, an exact-output
prefix, exact-output balancing, a negative serial stride and an ordinary
count too small to share.
