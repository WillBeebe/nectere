#!/usr/bin/env bash
# Build a private engine test binary via an overlay. No files written to internal/.
set -euo pipefail
cd "$(dirname "$0")"
here=$PWD
cd ../../../..
umask 077
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GOPROXY=off GOMAXPROCS=4 GOMEMLIMIT=300MiB
python3 - "$PWD/internal/engine/scale_probe_test.go" "$here/scale.gotxt" >"$tmp/overlay.json" <<'PY'
import json,sys
print(json.dumps({"Replace": {sys.argv[1]:sys.argv[2]}}))
PY
go test -mod=readonly -overlay "$tmp/overlay.json" -vet=off -c -o "$tmp/probe" ./internal/engine
cd internal/engine
if [[ $# -eq 0 ]]; then
    set -- tree:15 tree:1000 tree:5000 tree:20000 chain:1000 chain:2000
fi
for shape in "$@"; do
    DAG_PROBE_CASE="$shape" "$tmp/probe" -test.run '^TestPrivateDAGScale$' -test.timeout=90s -test.v > "$tmp/out" 2>&1 ||
        { cat "$tmp/out" >&2; exit 1; }
    sed -n 's/^SCALE //p' "$tmp/out"
done
