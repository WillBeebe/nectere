#!/bin/sh
set -eu
src=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$src" rev-parse --show-toplevel)
out=$(mktemp -d)
cp "$src"/../../main.go "$src"/../../model.go "$src"/trust.go "$src"/follow/ablation.go "$out/"
sed 's/^func main() {/func standalone() {/' "$src/../../selfplay.go" > "$out/selfplay.go"
sed 's/^func main() {/func single() {/' "$src/../combined.go" > "$out/combined.go"
cd "${FARI_WIRE:-$root/../fari/wire}"
export GOWORK=off GOPROXY=off CGO_ENABLED=0
go build -mod=readonly -trimpath -o "$out/trust" "$out"/*.go
echo "$out/trust"
