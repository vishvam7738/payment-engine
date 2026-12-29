#!/usr/bin/env bash
# Runs the API, the worker and the fake bank together. Ctrl+C stops them all.
set -euo pipefail
cd "$(dirname "$0")/.."

go build -o bin/ ./cmd/api ./cmd/worker ./cmd/bank
trap 'kill $(jobs -p) 2>/dev/null; wait' EXIT
trap exit INT TERM

./bin/bank &
./bin/worker &
./bin/api &

# Stop everything if any of the three stops.
while [ "$(jobs -pr | wc -l)" -eq 3 ]; do sleep 1; done
echo "one of the programs stopped, so stopping the rest" >&2
exit 1
