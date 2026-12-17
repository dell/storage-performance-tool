#!/usr/bin/env bash
set -eu
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../../cli"
overlay=$(mktemp)
trap 'rm -f "$overlay"' EXIT
node -e 'console.log(JSON.stringify({Replace:{[process.argv[1]]:process.argv[2]}}))' \
  "$PWD/internal/scenario/native_config_test.go" "$here/generate_test.go" > "$overlay"
NATIVE_CONFIG_FIXTURES="$here/scenarios.json" go test -count=1 -overlay "$overlay" ./internal/scenario -run '^TestNativeConfigFixtures$'
