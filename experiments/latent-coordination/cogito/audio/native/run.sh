#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")"
here="$PWD"
tmp=$(mktemp -d "$here/.diagnostic.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
cd "${FARI_WIRE:-../../../../../../fari/wire}"
revision=$(git rev-parse HEAD)
export GOPROXY=off GOWORK=off GOTOOLCHAIN=local
go build -mod=readonly -o "$tmp/measure" "$here/measure.go"
cd "$tmp"
./measure "$revision" > results.json
for f in lesson.wav answer.wav results.json; do mv "$f" "$here/$f"; done
cat "$here/results.json"
