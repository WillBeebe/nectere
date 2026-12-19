#!/bin/sh
set -eu
src=$(cd "$(dirname "$0")" && pwd)
local=$src
here=$(cd "$src/.." && pwd)
src=$(cd "$here/.." && pwd)
root=$(git -C "$src" rev-parse --show-toplevel)
out=$(mktemp -d)
cp "$src"/../../../../main.go "$src"/../../../../model.go "$src"/../../follow/ablation.go "$src"/../lesson.go "$src"/../probe.go "$src"/*.go "$here"/arena.go "$here"/evolution.go "$here"/library.go "$local"/*.go "$out/"
sed 's/^func main() {/func standalone() {/' "$src/../../../../selfplay.go" > "$out/selfplay.go"
sed 's/^func main() {/func single() {/' "$src/../../../combined.go" > "$out/combined.go"
sed 's/^func main() {/func trustMain() {/' "$src/../../trust.go" > "$out/trust.go"
sed 's/^func main() {/func twoPlayers() {/' "$src/../peers.go" > "$out/peers.go"
cd "${FARI_WIRE:-$root/../fari/wire}"
export GOWORK=off GOPROXY=off CGO_ENABLED=0
go build -mod=readonly -trimpath -o "$out/population" "$out"/*.go
echo "$out/population"
