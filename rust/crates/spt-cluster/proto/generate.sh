#!/usr/bin/env bash
# Developer-only regeneration. Normal Cargo builds use the checked-in module.
set -euo pipefail
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
mkdir "$tmp/src"
cat >"$tmp/Cargo.toml" <<'TOML'
[package]
name = "spt-session-codegen"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
tonic-prost-build = "=0.14.11"
prost-build = "=0.14.6"
TOML
cat >"$tmp/src/main.rs" <<'RS'
fn main() -> std::io::Result<()> {
    tonic_prost_build::configure()
        .out_dir(std::env::args().nth(1).unwrap())
        .compile_protos(&["session.proto"], &["."])
}
RS
cargo run --manifest-path "$tmp/Cargo.toml" -- "$tmp"
cp "$tmp/spt.cluster.v1.rs" ../src/session/wire.rs
rustfmt --edition 2024 ../src/session/wire.rs
