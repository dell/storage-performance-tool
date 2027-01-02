#!/usr/bin/env bash
# Build spt for Linux systems with glibc 2.28 or newer, for the platform of this
# host. usage: build-linux.sh TARGET_DIRECTORY
# An executable needs the library of C of the system that it was linked on, so
# this links it in an old one. Cargo and its crates come from this host.
set -euo pipefail
target=${1:?a directory for the output of Cargo is needed}
mkdir -p "$target"
target=$(realpath "$target")
cd "$(dirname "$0")/../.."

# manylinux_2_28, 2027.01.01-2
case $(uname -m) in
    x86_64) image=quay.io/pypa/manylinux_2_28_x86_64@sha256:8b07e7e2192a5b19e30453e93b3e7298989f8f8170a1b067a4c997d94a721851 ;;
    aarch64) image=quay.io/pypa/manylinux_2_28_aarch64@sha256:b646bdac16619cbb3eb9aa48439b707942ec821a51803d12df3478cb1c2739cb ;;
    *) echo "no release for $(uname -m)" >&2; exit 1 ;;
esac

toolchain=$(cd rust && rustc --print sysroot)
cargo fetch --locked --manifest-path rust/Cargo.toml
# Cargo keeps its locks next to the crates, so that directory is writable.
home=$(realpath "${CARGO_HOME:-$HOME/.cargo}")
# A linked worktree has its repository elsewhere.
git=$(realpath "$(git rev-parse --git-common-dir)")
exec docker run --rm --init --name "spt-build-linux-$$" --network none --user "$(id -u):$(id -g)" \
    --volume "$PWD:$PWD" --volume "$git:$git:ro" --volume "$target:$target" --volume "$home:$home" \
    --volume "$toolchain:$toolchain:ro" --workdir "$PWD/rust" \
    --env HOME=/tmp --env CARGO_HOME="$home" --env CARGO_TARGET_DIR="$target" --env CARGO_TERM_COLOR \
    --env SPT_BUILD_RELEASE --env SPT_BUILD_REVISION --env SOURCE_DATE_EPOCH \
    "$image" bash -c "PATH=$toolchain/bin:\$PATH exec cargo build --release --locked --offline -p spt-bin --bin spt"
