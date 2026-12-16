#!/bin/bash

# run spt tests locally

: "${S3_ENDPOINT:=http://127.0.0.1:9000}"
: "${S3_ACCESS_KEY:=AWS_ACCESS_KEY_ID_EXAMPLE}"
: "${S3_SECRET_KEY:=AWS_SECRET_ACCESS_KEY_EXAMPLE}"

echo "=== Run S3 Write test ==="
echo

./spt --headless --verbose run write \
  --generate-only \
  --keep-scenario \
  --endpoint "${S3_ENDPOINT}" \
  --access-key "${S3_ACCESS_KEY}" \
  --secret-key "${S3_SECRET_KEY}" \
  --bucket testwrites \
  --threads 4 \
  --object-size 1MB \
  --object-count 1000 \
  --cleanup

echo "=== Test Complete ==="
echo
