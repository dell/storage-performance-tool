#!/usr/bin/env bash
# Verify the committed source archive, including any fixtures outside rust/.
set -euo pipefail
cd "$(dirname "$0")/../.."
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
revision=$(git rev-parse HEAD)
git archive "$revision" | tar -x -C "$scratch"
cd "$scratch/rust"
unset SPT_BUILD_RELEASE SPT_BUILD_REVISION SOURCE_DATE_EPOCH

# Only the vendor step can fetch crates. Keep its generated source replacement
# with the archive and start each build with empty dependency and build caches.
mkdir -p .cargo
cargo vendor --locked vendor > .cargo/config.toml
export CARGO_NET_OFFLINE=true
build_profile() {
    echo "Building offline ($1)"
    export CARGO_HOME="$scratch/home-$1"
    export CARGO_TARGET_DIR="$scratch/target-$1"
    shift
    cargo build --release --locked --offline -p spt-bin --bin spt "$@"
    "$CARGO_TARGET_DIR/release/spt" version | grep -Fx "commit: $revision"
}

build_profile default
build_profile spec-core --no-default-features
