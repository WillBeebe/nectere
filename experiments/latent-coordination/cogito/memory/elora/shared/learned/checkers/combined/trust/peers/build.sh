#!/bin/sh
set -eu
src=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$src" rev-parse --show-toplevel)
out=$(mktemp -d)
cp "$src"/../../../main.go "$src"/../../../model.go "$src"/../follow/ablation.go "$src"/peers.go "$src"/lesson.go "$src"/probe.go "$out/"
sed 's/^func main() {/func standalone() {/' "$src/../../../selfplay.go" > "$out/selfplay.go"
sed 's/^func main() {/func single() {/' "$src/../../combined.go" > "$out/combined.go"
sed 's/^func main() {/func trustMain() {/' "$src/../trust.go" > "$out/trust.go"
cd "${FARI_WIRE:-$root/../fari/wire}"
export GOWORK=off GOPROXY=off CGO_ENABLED=0
go build -mod=readonly -trimpath -o "$out/peers" "$out"/*.go
echo "$out/peers"
