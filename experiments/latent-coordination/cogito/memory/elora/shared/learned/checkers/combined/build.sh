#!/bin/sh
set -eu
src=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$src" rev-parse --show-toplevel)
out=$(mktemp -d)
# Compile with the unchanged move, training and CUDA routines from the parent.
cp "$src"/../main.go "$src"/../model.go "$src"/combined.go "$out/"
sed 's/^func main() {/func standalone() {/' "$src/../selfplay.go" > "$out/selfplay.go"
if [ "${1:-}" = repeated ]; then
  sed "s/^func main() {/func single() {/" "$src/combined.go" > "$out/combined.go"
  cp "$src/repeated/repeated.go" "$out/"
fi
cd "${FARI_WIRE:-$root/../fari/wire}"
export GOWORK=off GOPROXY=off CGO_ENABLED=0
go build -mod=readonly -trimpath -o "$out/experiment" "$out"/*.go
echo "$out/experiment"
