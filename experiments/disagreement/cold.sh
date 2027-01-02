#!/bin/sh
set -eu
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GOWORK=off
cp go.mod "$tmp/cold.mod"
cp go.sum "$tmp/cold.sum"
go mod edit -modfile="$tmp/cold.mod" -replace="github.com/WillBeebe/cogitamus=$(cd ../cogitamus && pwd)"
printf '%s\n' '{"Replace":{"internal/cogitamus/cold_test.go":"experiments/disagreement/testdata/cold_test.go"}}' > "$tmp/overlay.json"
go test -modfile="$tmp/cold.mod" -overlay="$tmp/overlay.json" -mod=readonly -count=1 -v ./internal/cogitamus -run '^TestColdReview$'
