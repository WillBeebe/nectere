#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -f "$work/peer"; rmdir "$work"' EXIT
export TALK_MIND="$work/peer"
talk="$PWD/../../talk"
wire="${FARI_WIRE:-$PWD/../../../../../../fari/wire}"
(cd "$wire" && GOWORK=off GOPROXY=off go build -mod=readonly -o "$TALK_MIND" "$talk/mind.go" "$talk/pointer.go")
python3 -B memory.py peer
python3 -B evidence.py
