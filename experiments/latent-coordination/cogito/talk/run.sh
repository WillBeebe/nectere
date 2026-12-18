#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
root="$PWD"
work="$(mktemp -d)"
trap 'rm -f "$work/mind"; rmdir "$work"' EXIT
export TALK_MIND="$work/mind"
wire="${FARI_WIRE:-$root/../../../../../fari/wire}"
python="${VOICE_PYTHON:-$HOME/repos/mothers/bin/voice-env/bin/python}"
(cd "$wire" && GOWORK=off GOPROXY=off go build -mod=readonly -o "$TALK_MIND" "$root/mind.go" "$root/pointer.go")
case "${1:-}" in
  test) "$python" -B -m unittest -v test_talk ;;
  demo) "$python" -B demo.py ;;
  evaluate) "$python" -B evaluate.py ;;
  *) "$python" -B server.py "$@" ;;
esac
