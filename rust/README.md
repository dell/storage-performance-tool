# Native SPT preview

This workspace contains the experimental bake-off tools and the first commands of
the native CLI. From this directory, run the following with a recent Rust toolchain.

```sh
cargo build --locked -p spt-bin
./target/debug/spt --version
./target/debug/spt version
./target/debug/spt version --json
```

The two text commands print the same three lines as the Go CLI. The native binary
has no workload drivers yet, so its feature list is empty. Use the existing CLI
and engine to run workloads.

## Engine Build Identity

The native JSON record uses schema 2. It keeps the schema 1 fields and requires
`target` (the Cargo target triple) and `features` (sorted, unique compiled
capabilities). The product is `spt-engine`. The bake-off tool's `--version` and
`GET /version` keep schema 1 with additive fields for the Go client. The Go client
ignores those fields and treats a schema 2 response as unsupported.

The native comparison checks version, full revision, development and dirty
flags across both schemas. It checks target and features only between native
records. A Java record can therefore prove a mismatch even if it omits both
fields. Only complete schema 2 records can establish consistency. Build time
is recorded separately from the comparison.

Callers must also check `EngineBuildInfo::status()` for each decoded record.
A malformed response or an invalid supported record stops collection. An
incomplete record can still supply evidence of a mismatch. The comparison
itself does not authorize a distributed run.

The workspace version and target come from Cargo. A Git checkout supplies the full
revision and commit timestamp. `git archive` substitutes both into
[archive.txt](crates/spt-build-info/archive.txt). A source copy without either
source of provenance reports `unknown` for missing values. Without Git, dirty
state is `null`. Build-time inputs are never read again at runtime.

- `SOURCE_DATE_EPOCH` sets the UTC build time in Unix seconds. A blank value
  falls back to the commit time.
- `SPT_BUILD_REVISION` supplies a full 40- or 64-digit hexadecimal revision.
  The build normalizes it to lowercase. In a development build this override
  can differ from the checkout, whose dirty state is still reported.
- `SPT_BUILD_RELEASE=true` requires a clean Git checkout, a matching revision
  and a known timestamp. A Cargo release profile alone still produces a
  development record. Archives cannot prove a clean checkout.

## Checks

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
```

To test the compatibility endpoint on Linux with Go installed and a Git checkout,
run the following from this directory. It starts a temporary loopback listener
and runs the existing Go collector against the Rust version response.

```sh
cargo test --locked -p spt-bakeoff --test version -- --include-ignored
```

Run [tests/archive.sh](tests/archive.sh) from a clean checkout with dependencies
cached to verify that an offline archive retains the commit and timestamp even
when it reuses the checkout's Cargo build directory. The script also checks
release validation, dirty sources and linked checkouts with inherited Git settings.
