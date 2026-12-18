#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
umask 077
export GOPROXY=off
export MODE="${MODE:-stock}"
python3 experiments/latent-coordination/scale/overlay.py "$PWD" "$work" "$MODE"
go test -mod=readonly -overlay="$work/overlay.json" -c -o "$work/probe" ./internal/swarm
cd internal/swarm
for sample in "$@"; do
 IFS=: read -r tasks members fan <<< "$sample"
 export PROBE_TASKS="$tasks" PROBE_MEMBERS="$members" PROBE_FAN="$fan"
 echo "Tasks / members / fan-out: $sample" >&2
 GOMEMLIMIT=128MiB "$work/probe" -test.timeout=180s -test.run='^TestParkedScale$' -test.v >"$work/log" 2>&1 || { tail -30 "$work/log" >&2; exit 1; }
 sed -n 's/^SCALE //p' "$work/log"
done
