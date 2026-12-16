#!/usr/bin/env bash
# Exercise an offline git archive with the same Cargo cache as the checkout.
set -euo pipefail
cd "$(dirname "$0")/../.."
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export CARGO_TARGET_DIR="$scratch/target"
unset SPT_BUILD_RELEASE SPT_BUILD_REVISION SOURCE_DATE_EPOCH
build_version() {
    cargo build --manifest-path "$1/rust/Cargo.toml" --locked --offline -q -p spt-bin
    "$CARGO_TARGET_DIR/debug/spt" version
}

revision=$(git rev-parse HEAD)
checkout=$(build_version .)
grep -Fx "commit: $revision" <<<"$checkout"
mkdir "$scratch/archive"
git archive HEAD rust | tar -x -C "$scratch/archive"
archived=$(build_version "$scratch/archive")
diff -u <(echo "$checkout") <(echo "$archived")
# A plain copy carries no provenance, even when the parent is a Git repository.
git init -q "$scratch"
cp rust/crates/spt-build-info/archive.txt "$scratch/archive/rust/crates/spt-build-info/archive.txt"
copied=$(build_version "$scratch/archive")
grep -Fx 'commit: unknown' <<<"$copied"
grep -Fx 'built: unknown' <<<"$copied"
