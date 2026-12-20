#!/bin/sh
# Run with FARIC pointing to a Fari compiler with the async Go target.
set -eu
cd "$(dirname "$0")"
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
"${FARIC:-faric}" go -async -package turnpolicy actor.fari >"$tmp"
case "${1:---check}" in
  --write) cp "$tmp" policy_gen.go ;;
  --check) diff -u policy_gen.go "$tmp" ;;
  *) echo "usage: $0 [--check|--write]" >&2; exit 2 ;;
esac
