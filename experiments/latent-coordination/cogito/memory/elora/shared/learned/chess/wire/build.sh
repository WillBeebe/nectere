#!/bin/sh
set -eu
src=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$src" rev-parse --show-toplevel)
out=$(mktemp -d)
cd "${FARI_WIRE:-$root/../fari/wire}"
export GOWORK=off GOPROXY=off CGO_ENABLED=0
go build -mod=readonly -trimpath -o "$out/wire" "$src/main.go"
echo "$out/wire"
