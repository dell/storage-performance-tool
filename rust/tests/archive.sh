#!/usr/bin/env bash
# Exercise an offline git archive with the same Cargo cache as the checkout.
set -euo pipefail
cd "$(dirname "$0")/../.."
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export CARGO_TARGET_DIR="$scratch/target"
unset SPT_BUILD_RELEASE SPT_BUILD_REVISION SOURCE_DATE_EPOCH
build_cli() {
    cargo build --manifest-path "$1/rust/Cargo.toml" --locked --offline -q -p spt-bin
}
build_version() {
    build_cli "$1" || return 1
    "$CARGO_TARGET_DIR/debug/spt" version
}
expect_rejection() {
    if build_cli "$1" 2>"$scratch/rejection"; then
        echo "Expected build failure: $2" >&2
        exit 1
    fi
    grep -Fq "$2" "$scratch/rejection" || { cat "$scratch/rejection" >&2; exit 1; }
}

revision=$(git rev-parse HEAD)
checkout=$(build_version .)
grep -Fx "commit: $revision" <<<"$checkout"
# Git configuration must not decorate the machine-readable commit, even on a signed tip.
configured=$(GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=log.showSignature GIT_CONFIG_VALUE_0=true \
    SOURCE_DATE_EPOCH="" build_version .)
diff -u <(echo "$checkout") <(echo "$configured")
SOURCE_DATE_EPOCH=bad expect_rejection . 'build epoch must be representable'
SPT_BUILD_REVISION="${revision:0:12}" expect_rejection . 'full Git object ID'

mkdir "$scratch/archive"
git archive HEAD rust | tar -x -C "$scratch/archive"
archived=$(build_version "$scratch/archive")
diff -u <(echo "$checkout") <(echo "$archived")
SPT_BUILD_RELEASE=true expect_rejection "$scratch/archive" 'release builds require a clean checkout'

# A plain copy carries no provenance, even when the parent is a Git repository.
git init -q "$scratch"
cp rust/crates/spt-build-info/archive.txt "$scratch/archive/rust/crates/spt-build-info/archive.txt"
copied=$(build_version "$scratch/archive")
grep -Fx 'commit: unknown' <<<"$copied"
grep -Fx 'built: unknown' <<<"$copied"

# Simulate a hook running Cargo in a linked checkout of a different repository.
# Keep the fixture and its worktree metadata entirely in the temporary directory.
git -C "$scratch/archive" init -q
git -C "$scratch/archive" add -f rust
git -C "$scratch/archive" -c user.name=Fixture -c user.email=fixture@example.invalid \
    -c commit.gpgSign=false commit -qm 'Provenance fixture'
git -C "$scratch/archive" worktree add -q --detach "$scratch/linked" HEAD
expected=$(git -C "$scratch/linked" rev-parse HEAD)
GIT_DIR="$scratch/.git" GIT_WORK_TREE="$scratch" GIT_INDEX_FILE="$scratch/.git/index" \
    SPT_BUILD_RELEASE=true SPT_BUILD_REVISION="$(echo "$expected" | tr 'a-f' 'A-F')" \
    build_cli "$scratch/linked"
"$CARGO_TARGET_DIR/debug/spt" version | grep -Fx "commit: $expected"
SPT_BUILD_RELEASE=true SPT_BUILD_REVISION="$revision" \
    expect_rejection "$scratch/linked" 'release builds require a clean checkout'
touch "$scratch/linked/untracked"
SPT_BUILD_RELEASE=true expect_rejection "$scratch/linked" 'release builds require a clean checkout'
rm "$scratch/linked/untracked"
echo 'dirty' >> "$scratch/linked/rust/README.md"
SPT_BUILD_RELEASE=true expect_rejection "$scratch/linked" 'release builds require a clean checkout'
