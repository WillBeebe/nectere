#!/bin/sh
set -eu
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
r=experiments/latent-coordination/cogito/memory/experience/readers/localization
printf '{"Replace":{"%s/repair_test.go":"experiments/disagreement/testdata/repair_test.go","internal/swarm/host_test.go":"experiments/disagreement/testdata/host_test.go"}}\n' "$r" > "$tmp/map.json"
go test -overlay="$tmp/map.json" -count=1 -v -mod=readonly "./$r" -run '^TestShadowRepair$'
if [ -n "${PLAN_DIRS:-}" ];then
go test -overlay="$tmp/map.json" -count=1 -v -mod=readonly ./internal/swarm -run '^TestShadowHost$'
fi
