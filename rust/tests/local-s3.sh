#!/usr/bin/env bash
# Local functional qualification. Never use the developer's credentials or buckets.
set -euo pipefail
unset DOCKER_CONTEXT
export DOCKER_HOST=unix:///var/run/docker.sock
binary=$(realpath "${1:-rust/target/debug/spt}")
work=$(mktemp -d)
name="spt-m1-seaweed-$$"
cleanup() {
    docker rm -f "$name" >/dev/null 2>&1 || true
    rm -rf -- "$work"
}
trap cleanup EXIT
cd "$work"
AWS_ACCESS_KEY_ID=$(openssl rand -hex 8)
AWS_SECRET_ACCESS_KEY=$(openssl rand -hex 24)
export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
docker run -d --name "$name" -p 127.0.0.1::8333 -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
    --entrypoint weed chrislusf/seaweedfs:4.47 mini -dir=/tmp/store -ip.bind=0.0.0.0 >/dev/null
endpoint="http://$(docker port "$name" 8333/tcp)"
[[ "$endpoint" == http://127.0.0.1:* ]]
for _ in {1..100}; do
    if curl --silent --max-time 1 -o /dev/null "$endpoint/"; then break; fi
    sleep 0.2
done
run_native_s3() {
    env -i HOME="$work" PATH="$PATH" S3_ACCESS_KEY="$AWS_ACCESS_KEY_ID" S3_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
        "$binary" run "$@" -b native-fixture -e "$endpoint" -t 4 -o 4KiB --headless
}
run_native_s3 write -n 17 --save-items --log-dir write
items=(write/log/*/items.csv)
[[ $(wc -l < "${items[0]}") == 17 ]]
run_native_s3 read --items-file "${items[0]}" -n 43 --log-dir read
run_native_s3 read --seed-objects 7 -n 15 --shuffle --shuffle-batch-size 3 --cleanup --read-phase-pause-seconds 1 --log-dir phases
# Both lists have more than one page. The second one is not divided.
verify_native_s3() {
    env -i HOME="$work" PATH="$PATH" S3_ACCESS_KEY="$AWS_ACCESS_KEY_ID" S3_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
        "$binary" run "$@" -b native-verify -e "$endpoint" -t 4 --headless
}
for prefix in "a+b/ü 1/" "a+b/2/" "c/"; do
    verify_native_s3 write-verify -n 1205 -o 1KiB --prefix "$prefix" --log-dir "stored-${prefix%%/*}-${#prefix}"
done
verify_native_s3 read-verify --prefix "a+b/" --log-dir listed
verify_native_s3 read-verify --object-count 1500 --versions all --log-dir versions
if AWS_SECRET_ACCESS_KEY=invalid run_native_s3 write -n 1 --log-dir refused; then
    echo "server accepted an invalid signature" >&2
    exit 1
fi
python3 - <<'PY'
import json, os, pathlib
for home, expected in [('write', [17]), ('read', [43]), ('phases', [7, 15, 7])]:
    counts = []
    for file in sorted(pathlib.Path(home).glob('log/*/custody.json')):
        data = json.loads(file.read_bytes())
        assert data['terminally_reconciled']
        assert data['selected'] == data['accepted']
        counts.append(data['accepted'])
    assert counts == expected, counts
for home, source, selected in [('listed', 2410, 2410), ('versions', 3615, 1500)]:
    summary = json.loads(pathlib.Path(home, 'index.json').read_bytes())['integrity']
    assert summary['complete'] and summary['verified_count'] == summary['selection_count'] == selected, summary
    assert summary['selection_source_count'] == source, summary
for file in pathlib.Path().glob('*/log/*/*'):
    for name in ['AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY']:
        assert os.environ[name].encode() not in file.read_bytes(), 'credential in output'
print('Passed signed S3 write, manifest reuse, seed/read/cleanup, listing and credential checks')
PY
