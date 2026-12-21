#!/usr/bin/env bash
# Audit the executable's normal and build dependencies across all targets.
set -euo pipefail
cd "$(dirname "$0")/.."

check_profile() {
    echo "Checking spt-bin ($1)"
    shift
    # A transitive Tokio process feature installs a shared orphan queue
    # on every engine shard. Audit the same non-test graph as cargo-deny.
    cargo tree --locked -p spt-bin --target all --edges normal,build \
        --prefix none --format '{p}|{f}|' "$@" |
        awk -F '[|]' '
            $1 ~ /^tokio v/ {
                seen = 1
                if ($2 ~ /(^|,)process(,|$)/) {
                    print "spt-bin must not enable tokio/process" > "/dev/stderr"
                    exit 1
                }
            }
            END { if (!seen) exit 1 }
        '
    cargo deny --locked --manifest-path crates/spt-bin/Cargo.toml \
        --config deny.toml --exclude-dev "$@" \
        check licenses bans sources --show-stats --allow license-not-encountered
}

check_profile default
check_profile spec-core --no-default-features
