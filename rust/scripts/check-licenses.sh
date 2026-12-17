#!/usr/bin/env bash
# Audit the executable's normal and build dependencies across all targets.
set -euo pipefail
cd "$(dirname "$0")/.."

check_profile() {
    echo "Checking spt-bin ($1)"
    shift
    cargo deny --locked --manifest-path crates/spt-bin/Cargo.toml \
        --config deny.toml --exclude-dev "$@" \
        check licenses bans sources --show-stats --allow license-not-encountered
}

check_profile default
check_profile spec-core --no-default-features
