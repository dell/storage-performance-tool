# Native dependencies and build checks

The [Rust workflow](../../.github/workflows/rust.yml) builds the `spt` executable
from [spt-bin](../../rust/crates/spt-bin/Cargo.toml) on Linux GNU and macOS
(x86-64 and Arm64), and Windows MSVC (x86-64). Each runner builds and runs
the release binary and tests the version interface twice. The first build
uses Cargo defaults and becomes
[an archive for releases](../../rust/README.md#make-the-files-of-a-release).
The second, called `spec-core`, uses `--no-default-features`. Neither implies a
published release or changes the
[build identity rules](../../rust/README.md#engine-build-identity).

## Inspect the selected code

Run these commands from [the Rust workspace](../../rust/). The lockfile and
vendor directory include dependencies of other workspace members and optional
features. Use the package tree to identify what a particular build selects.

```sh
cargo tree --locked -p spt-bin --edges normal,build
cargo tree --locked -p spt-bin --edges normal,build --no-default-features
cargo install cargo-deny --locked --version 0.22.3
scripts/check-licenses.sh
```

Add `--target <triple>` to either tree command to inspect a different platform.
The [license check](../../rust/scripts/check-licenses.sh) applies
[deny.toml](../../rust/deny.toml) to the executable's normal and build
dependencies for both selections, covering all target conditions. It checks
licenses, bans and sources. An unused license allowance is harmless. A new
license outside the allowlist needs review before the build can pass.

The policy permits 0BSD and CC0-1.0. Review Unicode-DFS-2016 separately from
Unicode-3.0, and CDLA-Permissive-2.0 if adding the `webpki-roots` data set.
Avoid MPL-2.0 dependencies such as `option-ext`. The locked `aws-lc-sys`
0.48.0 declares an SPDX expression satisfied by the existing allowlist.
Its license file identifies the OpenSSL-derived code as Apache-2.0, so no
license override is needed. Recheck the license files on upgrades before
adding any crate-specific clarification.

## Native code and tools

Install stable Rust with Cargo, the host standard library and a linker.
Use GCC or Clang with development headers on Linux, Xcode Command Line Tools
on macOS, or current Visual Studio C++ Build Tools with C11 atomics support
and the Windows SDK on Windows. Have CMake available for native builds.

| Component when selected | Build inputs and runtime behavior |
| --- | --- |
| TLS and cryptography | `aws-lc-rs` uses `aws-lc-sys` to compile bundled AWS-LC C and assembly. The normal static build embeds this code. On Windows x86-64 install NASM to assemble from source. CI sets `AWS_LC_SYS_PREBUILT_NASM=1` to allow the crate's bundled objects if NASM is missing. Set it to `0` to forbid that fallback. |
| JavaScript scenarios | `rquickjs` uses `rquickjs-sys` to compile the QuickJS C sources bundled with the Rust bindings using `cc`. The resulting runtime is embedded. It requires no separate JavaScript installation. |
| Rust bindings | AWS-LC and QuickJS ship generated bindings for the five targets. Regenerating bindings with `bindgen` also needs Clang headers and a loadable libclang. |
| Linux bake-off | The experimental `spt-bakeoff` package can select io_uring and vendored OpenSSL. Building `openssl-src` requires Perl and Make. These are separate from the native CLI build. |

The executable needs only the C library and libgcc on Linux, the libraries of the
system on macOS, and nothing else on Windows, where the archive has the C runtime
linked in. [package.py](../../rust/scripts/package.py) checks this for each archive.
The Linux archives are linked with glibc 2.28, in the container image that
[build-linux.sh](../../rust/scripts/build-linux.sh) names by its digest.
RDMA runs load `libibverbs`, `libmlx5` and `librdmacm` with `dlopen`.
The build requires no `protoc`. Keep generated Prost sources in the
repository so offline builds need no protocol compiler. For uncompressed
S3 Tables output, keep Parquet default features disabled to avoid adding
native compression libraries.

## Reproduce the Linux offline check

With Bash, Git, tar and the toolchain installed, run
[`scripts/offline-build.sh`](../../rust/scripts/offline-build.sh) from the
Rust workspace. It exports the committed tree at `HEAD` and runs
`cargo vendor --locked` inside that archive. This preparation step may fetch
crates. The script then builds both profiles with `--release --locked --offline`
and a fresh Cargo home and target directory each time. It checks each
binary's reported revision against the archived commit and removes the
temporary files on exit. Cargo's offline mode restricts dependency fetching.
It does not sandbox arbitrary build scripts or supply the native toolchain.

The separate [archive test](../../rust/tests/archive.sh) exercises provenance
with a warm cache, including dirty and linked checkouts. The Linux Go canary
uses the [bake-off version test](../../rust/crates/spt-bakeoff/tests/version.rs)
to serve a legacy record over loopback to the existing Go collector.
